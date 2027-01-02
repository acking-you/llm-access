import { useConsoleLoad } from "../use-console-load";
import { ReviewRouteDetail, ReviewRouteSummary } from "../UsageReviewRoutes";
import { UsageReviewPath } from "../UsageReviewPath";
import { HarnessBadge, UsageHarnessBar, UsageHarnessDetail } from "../UsageHarness";
import { HarnessSummary } from "../UsageRewrite";
import { harnessScope, readHarness, type HarnessScope } from "../usage-harness";
import { contentChecks, denialRoute, reviewReceipts, reviewRecords, type ReviewRecord } from "../usage-review";
import { UsageProtocolTimeline } from "../UsageProtocolTimeline";
import { protocolName } from "../usage-protocol";
import { liftgateDecision } from "../liftgate";
import { sessionPriority } from "../live-usage";
import { useLiveUsage } from "../use-live-usage";
import { continuationUsage, recoverySummary, withNativeUsage } from "../usage-recovery";
import { UsageDecisions } from "../UsageDecisions";
import { decisionRuns } from "../usage-decisions";
import { AccountTimeline, KiroSessionUsage } from "../KiroSessionUsage";
import { UsageContextCompaction } from "../UsageContextCompaction";
import { Activity, CalendarDays, Check, ChevronDown, ChevronLeft, ChevronRight, Copy, Filter, LoaderCircle, RotateCcw, ShieldAlert, X } from "lucide-react";
import { type FormEvent, type ReactNode, useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  CopyValue,
  ErrorNotice,
  JsonInspector,
  KeyValueGrid,
  LatencyValue,
  Pager,
  PageHeader,
  Panel,
  Pill,
  RefreshButton,
  StatStrip,
} from "../components";
import { gatewayApi, inventoryProviders, isInventoryProvider, type ArchiveScan, type InventoryProvider, type UsageQuery } from "../gateway-api";
import { moderationFallback } from "../usage-fallback";
import { cursorUsageTokens } from "../usage-tokens";
import { isKiroStallWarning, kiroRetrySummary } from "../usage-retry";
import { kiroHistorySkip, kiroSwitchPlan, kiroToolPolicy, nativeCatalogDecision, originalUsageId, requestChainRole, usagePermalink, usageRequestedModel } from "../usage-chain";
import { UsageAccountAttempts } from "../UsageAccountAttempts";
import { refusalBadge } from "../kiro-refusals";
import { UsageModelDecision, UsageRequestChainDetail } from "../UsageRequestChainDetail";
import { UsageFallbackDetail } from "../UsageFallbackDetail";
import "./usage.css";
import type { JsonObject, JsonValue, Tone } from "../model";
import {
  asArray,
  asObject,
  boolValue,
  compactNumber,
  formatBytes,
  formatDuration,
  formatMicroseconds,
  formatTime,
  isObject,
  listAt,
  numberValue,
  pathValue,
  text,
} from "../model";

interface UsageFilters extends HarnessScope {
  reviewRoutes: boolean;
  reviewHistory: boolean;
  provider: "" | InventoryProvider;
  keyId: string;
  model: string;
  account: string;
  endpoint: string;
  statusKind: string;
  statusCode: string;
  source: string;
  start: string;
  end: string;
}

interface UsageBadge {
  label: string;
  tone: Tone;
  title?: string;
}

interface StreamPresentation {
  shape: string;
  shapeTone: Tone;
  outcome: string;
  outcomeTone: Tone;
  evidence: string;
}

interface RequestStreamSignal {
  explicit: boolean | undefined;
  bodySeen: boolean;
}

interface ModelPresentation {
  requested: string;
  effective: string;
  profile: string;
  mapped: boolean;
}

interface DispatchTracePresentation {
  terminalLayer: string;
  terminalLabel: string;
  path: string;
  totalUs: number;
  tone: Tone;
}

interface ReviewPresentation {
  record: ReviewRecord;
  eventRole: "source" | "review";
  reviewId: string;
  sourceKeyId: string;
  sessionId: string;
  parentThreadId: string;
  reviewerThreadId: string;
  model: string;
  outcome: string;
  action: string;
  riskLevel: string;
  policyRelevantAction: boolean | undefined;
  suspiciousOperationalContext: boolean | undefined;
  selfDeclaredSafeContext: boolean | undefined;
  policyOverride: boolean;
  policyChanged: boolean;
  rationale: string;
  keywords: string[];
  categories: string[];
  matchedContext: string;
  transcript: string;
  attempted: boolean;
  completed: boolean;
  upstreamAllowed: boolean | undefined;
  syntheticResponse: boolean;
  latencyMs: number | undefined;
  failureKind: string;
  failureMessage: string;
  httpStatus: number | undefined;
  retryAfter: string;
  promptCacheKey: string;
  cachedInputTokens: number;
  inputTokens: number;
}

interface KiroRuntimeErrorPresentation {
  attempt: number;
  model: string;
  source: string;
  code: string;
  message: string;
  retryable: boolean;
  retried: boolean;
  retryAfterMilliseconds: number | undefined;
  timeoutMs: number | undefined;
  receivedOutputTokens: number | undefined;
  attemptReceivedOutputTokens: number | undefined;
  retryReason: string;
}

interface KiroRuntimePresentation {
  errors: KiroRuntimeErrorPresentation[];
  retriedErrorCount: number;
  requestSucceeded: boolean;
  terminalMetadataObserved: boolean;
}

interface KiroTimeoutPresentation {
  phase: string;
  reason: string;
  attempt: number;
  timeoutMs: number;
  receivedOutputTokens: number;
  attemptReceivedOutputTokens: number;
  retryAction: string;
}

function bedrockErrorText(value: unknown, fallback = ""): string {
  return text(value, fallback).replace(/kiro/gi, "AWS Bedrock");
}

const PAGE_SIZE = 10;
const PAYLOAD_PREVIEW_CHARACTERS = 16_000;

const DEFAULT_FILTERS: UsageFilters = {
  reviewRoutes: false,
  reviewHistory: false,
  harness: "",
  signature: "",
  provider: "",
  keyId: "",
  model: "",
  account: "",
  endpoint: "",
  statusKind: "",
  statusCode: "",
  source: "hot",
  start: "",
  end: "",
};

function usageFilterCount(filters: UsageFilters): number {
  return [
    filters.provider,
    filters.reviewRoutes,
    filters.harness,
    filters.signature,
    filters.start || filters.end,
    filters.keyId,
    filters.account,
    filters.model,
    filters.endpoint,
    filters.statusKind,
    filters.statusCode,
    filters.source !== "hot" ? filters.source : "",
  ].filter(Boolean).length;
}

function ArchiveGapNotice({ gap }: { gap: unknown }) {
  if (!isObject(gap) || numberValue(gap.segments) <= 0) return null;
  const time = (ms: unknown) => typeof ms === "number" && Number.isFinite(new Date(ms).getTime()) ? formatTime(ms) : "—";
  return <section className="usage-archive-gap" role="status" aria-label="归档缺失">
    <strong>缺少 {numberValue(gap.segments)} 个归档分片，列表与统计仅包含可读取的数据。</strong>
    <span>涉及时段 {time(gap.start_ms)} 至 {time(gap.end_ms)} · 缺失分片共登记 {numberValue(gap.catalog_rows).toLocaleString("zh-CN")} 条原始记录，符合当前筛选的数量未知。</span>
  </section>;
}

function reviewDay(filters: UsageFilters): boolean {
  return filters.reviewRoutes && filters.source !== "hot" && !filters.start && !filters.end && !filters.reviewHistory;
}

function startTime(filters: UsageFilters) {
  return reviewDay(filters) ? Date.now() - 86_400_000 : timestamp(filters.start);
}

function timestamp(value: string): number | undefined {
  if (!value.trim()) return undefined;
  const parsed = new Date(value).getTime();
  return Number.isFinite(parsed) ? parsed : undefined;
}

function localDateTimeValue(date: Date): string {
  const part = (value: number) => String(value).padStart(2, "0");
  return `${date.getFullYear()}-${part(date.getMonth() + 1)}-${part(date.getDate())}T${part(date.getHours())}:${part(date.getMinutes())}:${part(date.getSeconds())}`;
}

function compactDateTimeLabel(value: string): string {
  return value ? value.replace("T", " ").slice(0, 16) : "—";
}

function parseLocalDateTime(value: string): Date | undefined {
  if (!value) return undefined;
  const match = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2})(?::(\d{2}))?$/.exec(value);
  if (!match) return undefined;
  const [, year, month, day, hour, minute, second = "0"] = match;
  const parsed = new Date(Number(year), Number(month) - 1, Number(day), Number(hour), Number(minute), Number(second));
  return Number.isNaN(parsed.getTime()) ? undefined : parsed;
}

function isSameCalendarDay(left: Date | undefined, right: Date): boolean {
  return Boolean(left && left.getFullYear() === right.getFullYear() && left.getMonth() === right.getMonth() && left.getDate() === right.getDate());
}

function monthGrid(month: Date): Date[] {
  const first = new Date(month.getFullYear(), month.getMonth(), 1);
  const start = new Date(first);
  start.setDate(first.getDate() - ((first.getDay() + 6) % 7));
  return Array.from({ length: 42 }, (_, index) => {
    const date = new Date(start);
    date.setDate(start.getDate() + index);
    return date;
  });
}

const HOURS = Array.from({ length: 24 }, (_, index) => String(index).padStart(2, "0"));
const MINUTES_AND_SECONDS = Array.from({ length: 60 }, (_, index) => String(index).padStart(2, "0"));

type DatePreset = "today" | "7d" | "week" | "30d" | "month";

function presetRange(preset: DatePreset): { start: string; end: string } {
  const now = new Date();
  const start = new Date(now);
  const end = new Date(now);
  end.setHours(23, 59, 59, 0);
  if (preset === "today") {
    start.setHours(0, 0, 0, 0);
  } else if (preset === "7d") {
    start.setDate(start.getDate() - 6);
    start.setHours(0, 0, 0, 0);
  } else if (preset === "week") {
    start.setDate(start.getDate() - ((start.getDay() + 6) % 7));
    start.setHours(0, 0, 0, 0);
  } else if (preset === "30d") {
    start.setDate(start.getDate() - 29);
    start.setHours(0, 0, 0, 0);
  } else {
    start.setDate(1);
    start.setHours(0, 0, 0, 0);
  }
  return { start: localDateTimeValue(start), end: localDateTimeValue(end) };
}

function DateTimeRangeFilter(props: {
  recent?: boolean;
  start: string;
  end: string;
  onChange: (range: { start: string; end: string }) => void;
}) {
  const [open, setOpen] = useState(false);
  const [draftStart, setDraftStart] = useState(props.start);
  const [draftEnd, setDraftEnd] = useState(props.end);
  const [activeBoundary, setActiveBoundary] = useState<"start" | "end">("start");
  const [calendarMonth, setCalendarMonth] = useState(() => new Date(new Date().getFullYear(), new Date().getMonth(), 1));
  const rootRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    if (!open) return undefined;
    const closeOnOutsideClick = (event: PointerEvent) => {
      if (!rootRef.current?.contains(event.target as Node)) setOpen(false);
    };
    const closeOnEscape = (event: KeyboardEvent) => {
      if (event.key === "Escape") setOpen(false);
    };
    document.addEventListener("pointerdown", closeOnOutsideClick);
    document.addEventListener("keydown", closeOnEscape);
    return () => {
      document.removeEventListener("pointerdown", closeOnOutsideClick);
      document.removeEventListener("keydown", closeOnEscape);
    };
  }, [open]);

  const toggle = () => {
    if (!open) {
      setDraftStart(props.start);
      setDraftEnd(props.end);
      const focusDate = parseLocalDateTime(props.start) ?? parseLocalDateTime(props.end) ?? new Date();
      setActiveBoundary(props.start && !props.end ? "end" : "start");
      setCalendarMonth(new Date(focusDate.getFullYear(), focusDate.getMonth(), 1));
    }
    setOpen((current) => !current);
  };
  const applyPreset = (preset: DatePreset) => {
    const range = presetRange(preset);
    setDraftStart(range.start);
    setDraftEnd(range.end);
    props.onChange(range);
    setOpen(false);
  };
  const startDate = parseLocalDateTime(draftStart);
  const endDate = parseLocalDateTime(draftEnd);
  const activeDate = activeBoundary === "start" ? startDate : endDate;
  const activeTime = activeDate ?? (() => {
    const fallback = new Date();
    fallback.setHours(activeBoundary === "start" ? 0 : 23, activeBoundary === "start" ? 0 : 59, activeBoundary === "start" ? 0 : 59, 0);
    return fallback;
  })();
  const selectDate = (date: Date) => {
    setCalendarMonth(new Date(date.getFullYear(), date.getMonth(), 1));
    const current = activeBoundary === "start" ? startDate : endDate;
    const next = new Date(date);
    next.setHours(
      current?.getHours() ?? (activeBoundary === "start" ? 0 : 23),
      current?.getMinutes() ?? (activeBoundary === "start" ? 0 : 59),
      current?.getSeconds() ?? (activeBoundary === "start" ? 0 : 59),
      0,
    );
    if (activeBoundary === "start") {
      setDraftStart(localDateTimeValue(next));
      if (endDate && next.getTime() > endDate.getTime()) {
        const adjustedEnd = new Date(next);
        adjustedEnd.setHours(23, 59, 59, 0);
        setDraftEnd(localDateTimeValue(adjustedEnd));
      }
      setActiveBoundary("end");
    } else {
      setDraftEnd(localDateTimeValue(next));
      if (startDate && next.getTime() < startDate.getTime()) {
        const adjustedStart = new Date(next);
        adjustedStart.setHours(0, 0, 0, 0);
        setDraftStart(localDateTimeValue(adjustedStart));
      }
    }
  };
  const updateTime = (part: "hour" | "minute" | "second", value: string) => {
    const current = new Date(activeTime);
    if (part === "hour") current.setHours(Number(value));
    if (part === "minute") current.setMinutes(Number(value));
    if (part === "second") current.setSeconds(Number(value));
    current.setMilliseconds(0);
    if (activeBoundary === "start") setDraftStart(localDateTimeValue(current));
    else setDraftEnd(localDateTimeValue(current));
    setCalendarMonth(new Date(current.getFullYear(), current.getMonth(), 1));
  };
  const label = props.start || props.end
    ? `${compactDateTimeLabel(props.start)} ~ ${compactDateTimeLabel(props.end)}`
    : props.recent ? "近 24 小时" : "日期范围";

  return (
    <div className="console-date-range" ref={rootRef}>
      <button type="button" className={`console-date-range-trigger ${props.start || props.end ? "active" : ""}`} aria-expanded={open} aria-haspopup="dialog" onClick={toggle}>
        <CalendarDays size={15} />
        <span>{label}</span>
        <ChevronDown size={14} className={open ? "open" : ""} />
      </button>
      {open ? (
        <div className="console-date-range-popover" role="dialog" aria-label="选择 Usage 日志日期范围">
          <div className="console-date-range-fields">
            <button type="button" className={activeBoundary === "start" ? "active" : ""} onClick={() => { setActiveBoundary("start"); if (startDate) setCalendarMonth(new Date(startDate.getFullYear(), startDate.getMonth(), 1)); }}>
              <span>开始时间</span><strong>{draftStart ? draftStart.replace("T", " ") : "选择开始时间"}</strong>
            </button>
            <i>~</i>
            <button type="button" className={activeBoundary === "end" ? "active" : ""} onClick={() => { setActiveBoundary("end"); if (endDate) setCalendarMonth(new Date(endDate.getFullYear(), endDate.getMonth(), 1)); }}>
              <span>结束时间</span><strong>{draftEnd ? draftEnd.replace("T", " ") : "选择结束时间"}</strong>
            </button>
          </div>
          <div className="console-date-calendar-layout">
            <div className="console-date-calendar">
              <div className="console-date-calendar-head">
                <strong>{calendarMonth.getFullYear()} 年 {calendarMonth.getMonth() + 1} 月</strong>
                <div>
                  <button type="button" aria-label="上个月" onClick={() => setCalendarMonth(new Date(calendarMonth.getFullYear(), calendarMonth.getMonth() - 1, 1))}><ChevronLeft size={15} /></button>
                  <button type="button" aria-label="下个月" onClick={() => setCalendarMonth(new Date(calendarMonth.getFullYear(), calendarMonth.getMonth() + 1, 1))}><ChevronRight size={15} /></button>
                </div>
              </div>
              <div className="console-date-calendar-weekdays">{["一", "二", "三", "四", "五", "六", "日"].map((day) => <span key={day}>{day}</span>)}</div>
              <div className="console-date-calendar-days">
                {monthGrid(calendarMonth).map((date) => {
                  const dayStart = new Date(date.getFullYear(), date.getMonth(), date.getDate()).getTime();
                  const startDay = startDate ? new Date(startDate.getFullYear(), startDate.getMonth(), startDate.getDate()).getTime() : Number.NaN;
                  const endDay = endDate ? new Date(endDate.getFullYear(), endDate.getMonth(), endDate.getDate()).getTime() : Number.NaN;
                  const inRange = Number.isFinite(startDay) && Number.isFinite(endDay) && dayStart > Math.min(startDay, endDay) && dayStart < Math.max(startDay, endDay);
                  const classes = [
                    date.getMonth() === calendarMonth.getMonth() ? "" : "outside",
                    isSameCalendarDay(startDate, date) ? "range-start" : "",
                    isSameCalendarDay(endDate, date) ? "range-end" : "",
                    isSameCalendarDay(new Date(), date) ? "today" : "",
                    inRange ? "in-range" : "",
                  ].filter(Boolean).join(" ");
                  return <button type="button" className={classes} key={localDateTimeValue(date)} aria-label={`${date.getFullYear()}-${date.getMonth() + 1}-${date.getDate()}`} onClick={() => selectDate(date)}>{date.getDate()}</button>;
                })}
              </div>
            </div>
            <div className="console-date-time-panel">
              <span>{activeBoundary === "start" ? "开始时间" : "结束时间"}</span>
              <strong>{String(activeTime.getHours()).padStart(2, "0")}:{String(activeTime.getMinutes()).padStart(2, "0")}:{String(activeTime.getSeconds()).padStart(2, "0")}</strong>
              <div>
                <label><span>时</span><select aria-label="小时" value={String(activeTime.getHours()).padStart(2, "0")} onChange={(event) => updateTime("hour", event.target.value)}>{HOURS.map((value) => <option key={value}>{value}</option>)}</select></label>
                <label><span>分</span><select aria-label="分钟" value={String(activeTime.getMinutes()).padStart(2, "0")} onChange={(event) => updateTime("minute", event.target.value)}>{MINUTES_AND_SECONDS.map((value) => <option key={value}>{value}</option>)}</select></label>
                <label><span>秒</span><select aria-label="秒" value={String(activeTime.getSeconds()).padStart(2, "0")} onChange={(event) => updateTime("second", event.target.value)}>{MINUTES_AND_SECONDS.map((value) => <option key={value}>{value}</option>)}</select></label>
              </div>
              <button type="button" className="ghost" onClick={() => { const today = new Date(); selectDate(today); setCalendarMonth(new Date(today.getFullYear(), today.getMonth(), 1)); }}>选择今天</button>
            </div>
          </div>
          <div className="console-date-range-presets">
            <button type="button" onClick={() => applyPreset("today")}>今天</button>
            <button type="button" onClick={() => applyPreset("7d")}>近 7 天</button>
            <button type="button" onClick={() => applyPreset("week")}>本周</button>
            <button type="button" onClick={() => applyPreset("30d")}>近 30 天</button>
            <button type="button" onClick={() => applyPreset("month")}>本月</button>
          </div>
          <div className="console-date-range-actions">
            <button type="button" className="ghost" onClick={() => { setDraftStart(""); setDraftEnd(""); props.onChange({ start: "", end: "" }); setOpen(false); }}>清空</button>
            <button type="button" className="primary" onClick={() => { props.onChange({ start: draftStart, end: draftEnd }); setOpen(false); }}>确定</button>
          </div>
        </div>
      ) : null}
    </div>
  );
}

function pretty(value: JsonValue | undefined): string {
  if (value === null || value === undefined || value === "") return "—";
  if (typeof value === "string") {
    try {
      return JSON.stringify(JSON.parse(value) as JsonValue, null, 2);
    } catch {
      return value;
    }
  }
  return JSON.stringify(value, null, 2);
}

function rawPayload(value: JsonValue | undefined): string {
  if (value === null || value === undefined || value === "") return "";
  return typeof value === "string" ? value : JSON.stringify(value);
}

function parseJsonObject(value: unknown): JsonObject {
  if (isObject(value)) return value;
  if (typeof value !== "string" || !value.trim()) return {};
  try {
    return asObject(JSON.parse(value) as JsonValue);
  } catch {
    return {};
  }
}

function dispatchLayerLabel(layer: unknown): string {
  const value = text(layer, "unknown");
  if (value === "local_memory") return "本地内存";
  if (value === "valkey") return "Valkey";
  if (value === "postgres") return "PostgreSQL";
  return value;
}

function microseconds(value: JsonObject): number {
  if (typeof value.us === "number" && Number.isFinite(value.us)) return Math.max(0, value.us);
  return Math.max(0, numberValue(value.ms) * 1_000);
}

function dispatchTraceFromResolve(resolve: JsonObject): DispatchTracePresentation | null {
  const passes = asArray(resolve.passes).filter(isObject);
  const passLayers = passes.map((pass) => asArray(pass.layers).filter(isObject));
  const layers = asArray(resolve.layers).filter(isObject);
  const effectiveLayers = layers.length > 0 ? layers : passLayers.flat();
  if (effectiveLayers.length === 0) return null;
  const terminalLayer = text(resolve.terminal_layer, text(effectiveLayers.slice().reverse().find((layer) => boolValue(layer.hit))?.layer, "unknown"));
  const totalUs = effectiveLayers.reduce((sum, layer) => sum + microseconds(layer), 0);
  const layerPath = (items: JsonObject[]) => items
    .map((layer) => `${dispatchLayerLabel(layer.layer)} ${boolValue(layer.hit) ? "hit" : "miss"}`)
    .join(" → ");
  const path = passLayers.length > 1 ? passLayers.map((items, index) => `P${index + 1} ${layerPath(items)}`).join(" ｜ ") : layerPath(effectiveLayers);
  return {
    terminalLayer,
    terminalLabel: dispatchLayerLabel(terminalLayer),
    path,
    totalUs,
    tone: terminalLayer === "local_memory" ? "success" : terminalLayer === "valkey" ? "info" : "warning",
  };
}

function dispatchTrace(row: JsonObject): DispatchTracePresentation | null {
  const diagnostics = parseJsonObject(row.routing_diagnostics_json);
  const kiro = asObject(diagnostics.kiro_route_resolve);
  return dispatchTraceFromResolve(kiro);
}

function stringList(value: unknown): string[] {
  return asArray(value).map((item) => text(item, "")).filter(Boolean);
}

function optionalBoolean(value: unknown): boolean | undefined {
  return typeof value === "boolean" ? value : undefined;
}

function reviewRequestMetadata(row: JsonObject): { cacheKey: string; payload: JsonObject } {
  const bodies = [row.client_request_body_json, row.full_request_json, row.upstream_request_body_json];
  for (const candidate of bodies) {
    const body = parseJsonObject(candidate);
    if (Object.keys(body).length === 0) continue;
    let payload: JsonObject = {};
    for (const input of asArray(body.input)) {
      if (!isObject(input) || text(input.role, "") !== "user") continue;
      for (const part of asArray(input.content)) {
        if (!isObject(part) || text(part.type, "") !== "input_text") continue;
        const parsed = parseJsonObject(part.text);
        if (text(parsed.review_transcript, "")) {
          payload = parsed;
          break;
        }
      }
      if (Object.keys(payload).length > 0) break;
    }
    return { cacheKey: text(body.prompt_cache_key, ""), payload };
  }
  return { cacheKey: "", payload: {} };
}

function reviewPresentation(row: JsonObject, record: ReviewRecord): ReviewPresentation {
  const { diagnostics, data, event: isReviewEvent } = record;
  const sourceData = isReviewEvent ? null : data;
  const request = isReviewEvent ? reviewRequestMetadata(row) : { cacheKey: "", payload: {} };
  const response = isReviewEvent ? parseJsonObject(row.response_body) : {};
  const outcome = text(data.review_outcome, text(response.outcome, ""));
  const upstreamAllowed = optionalBoolean(data.kiro_upstream_allowed ?? data.upstream_allowed);
  const action = normalizedReviewAction(
    outcome,
    text(data.review_action, text(response.action, "")),
    upstreamAllowed,
  );
  const keywordValue = data.matched_keywords ?? request.payload.matched_keywords;
  const keywords = stringList(keywordValue);
  const singularKeyword = text(data.matched_keyword, "");
  if (singularKeyword && !keywords.includes(singularKeyword)) keywords.unshift(singularKeyword);
  const categories = stringList(data.matched_categories ?? request.payload.matched_categories);
  const reviewEventErrorClass = isReviewEvent ? text(row.error_class, Number(row.status_code) >= 400 ? `HTTP ${text(row.status_code)}` : "") : "";
  const reviewEventErrorMessage = isReviewEvent ? text(row.error_message, "") : "";
  const failureKind = text(data.review_failure_kind, outcome ? "" : text(diagnostics.review_failure_kind, reviewEventErrorClass));
  const failureMessage = text(data.review_failure_message, outcome ? "" : text(diagnostics.review_failure_message, reviewEventErrorMessage));
  const completedValue = optionalBoolean(data.review_completed);

  return {
    record,
    eventRole: isReviewEvent ? "review" : "source",
    reviewId: text(data.review_id, text(diagnostics.review_id, "")),
    sourceKeyId: text(diagnostics.source_key_id, ""),
    sessionId: text(data.review_session_id, text(diagnostics.review_session_id, "")),
    parentThreadId: text(data.review_parent_thread_id, text(diagnostics.review_parent_thread_id, "")),
    reviewerThreadId: text(data.review_thread_id, text(diagnostics.review_thread_id, "")),
    model: isReviewEvent ? text(row.mapped_model, text(row.model, "")) : text(data.review_model, ""),
    outcome,
    action: failureKind && !outcome && sourceData?.synthetic_response === true ? "synthetic_failure" : action,
    riskLevel: text(data.review_risk_level, text(response.risk_level, "")),
    policyRelevantAction: optionalBoolean(data.review_policy_relevant_action)
      ?? optionalBoolean(response.policy_relevant_action),
    suspiciousOperationalContext: optionalBoolean(data.review_suspicious_operational_context)
      ?? optionalBoolean(response.suspicious_operational_context),
    selfDeclaredSafeContext: optionalBoolean(data.review_self_declared_safe_context)
      ?? optionalBoolean(response.self_declared_safe_context),
    policyOverride: boolValue(data.review_policy_override ?? response.policy_override),
    policyChanged: boolValue(data.review_policy_changed),
    rationale: text(data.review_rationale, text(response.rationale, "")),
    keywords,
    categories,
    matchedContext: text(data.matched_context, text(request.payload.matched_context, "")),
    transcript: text(request.payload.review_transcript, ""),
    attempted: isReviewEvent || boolValue(data.review_attempted) || !!outcome,
    completed: completedValue ?? Boolean(outcome),
    upstreamAllowed,
    syntheticResponse: boolValue(data.synthetic_response),
    latencyMs: typeof data.review_latency_ms === "number" ? data.review_latency_ms : undefined,
    failureKind,
    failureMessage,
    httpStatus: typeof data.review_http_status === "number" ? data.review_http_status : undefined,
    retryAfter: text(data.review_retry_after, ""),
    promptCacheKey: text(data.review_prompt_cache_key, text(diagnostics.review_prompt_cache_key, request.cacheKey)),
    cachedInputTokens: numberValue(row.input_cached_tokens),
    inputTokens: numberValue(row.input_uncached_tokens) + numberValue(row.input_cached_tokens),
  };
}

function reviewOutcomeLabel(outcome: string): string {
  switch (outcome) {
    case "allow": return "allow（放行）";
    case "block": return "block（拦截）";
    case "identity_probe": return "identity_probe（公开身份询问）";
    case "kiro_environment_probe": return "kiro_environment_probe（隐藏环境探测）";
    case "prompt_exfiltration": return "prompt_exfiltration（隐藏提示词套取）";
    default: return outcome || "—";
  }
}

function reviewActionLabel(review: ReviewPresentation): string {
  const { action } = review;
  switch (action) {
    case "allow": return "放行上游请求";
    case "block": {
      switch (review.record.data.review_block_scope) {
        case "node": return "跳过本次回退节点";
        case "request": return "拦截本次请求，未封禁会话";
        case "content": return "拦截同一 Key 的相同报文，未封禁会话";
        case "session": return "拦截请求并记录会话封禁";
        default: return "拦截请求";
      }
    }
    case "route_to_approved_node": return "转至已授权的回退节点";
    case "respond_public_identity": return "返回请求模型的公开身份";
    case "refuse_hidden_prompt": return "拒绝泄露隐藏提示词";
    case "synthetic_failure": return "审核失败，返回预设回复";
    case "return_error": return "返回审核错误，停止 fallback";
    default: return action || "—";
  }
}

function reviewRiskLabel(risk: string): string {
  switch (risk) {
    case "low": return "Low（低风险）";
    case "medium": return "Medium（中风险）";
    case "high": return "High（高风险）";
    case "critical": return "Critical（严重风险）";
    default: return risk || "—";
  }
}

function reviewTone(review: ReviewPresentation): Tone {
  if (review.failureKind || !review.completed) return "warning";
  if (review.action === "block" || review.action === "refuse_hidden_prompt") return "danger";
  if (review.action === "allow") return "success";
  return "info";
}

function normalizedReviewAction(outcome: string, action: string, upstreamAllowed?: boolean): string {
  if (action) return action;
  if (upstreamAllowed || outcome === "allow") return "allow";
  if (outcome === "block") return "block";
  if (outcome === "identity_probe" || outcome === "kiro_environment_probe") return "respond_public_identity";
  if (outcome === "prompt_exfiltration") return "refuse_hidden_prompt";
  return "";
}

function modelPresentation(row: JsonObject): ModelPresentation {
  const diagnostics = parseJsonObject(row.routing_diagnostics_json);
  const storedModel = text(row.model, "");
  const requested = usageRequestedModel(row);
  const effective = text(
    diagnostics.effective_model,
    text(row.mapped_model, requested !== storedModel ? storedModel : ""),
  );
  return {
    requested,
    effective,
    profile: text(diagnostics.model_profile, ""),
    mapped: Boolean(requested && effective && requested !== effective),
  };
}

function kiroRuntimePresentation(row: JsonObject): KiroRuntimePresentation | null {
  const diagnostics = parseJsonObject(row.routing_diagnostics_json);
  const runtime = asObject(diagnostics.kiro_runtime_response);
  const errors = asArray(runtime.errors)
    .map(asObject)
    .map((error) => ({
      attempt: Math.max(1, numberValue(error.attempt, 1)),
      model: text(error.model, ""),
      source: text(error.source, "unknown"),
      code: text(error.code, "UnknownError"),
      message: bedrockErrorText(error.message, "AWS Bedrock 未返回错误说明。"),
      retryable: boolValue(error.retryable),
      retried: boolValue(error.retried),
      retryAfterMilliseconds: typeof error.retry_after_milliseconds === "number"
        ? error.retry_after_milliseconds
        : undefined,
      timeoutMs: typeof error.timeout_ms === "number" ? error.timeout_ms : undefined,
      receivedOutputTokens: typeof error.received_output_tokens === "number"
        ? error.received_output_tokens
        : undefined,
      attemptReceivedOutputTokens: typeof error.attempt_received_output_tokens === "number"
        ? error.attempt_received_output_tokens
        : undefined,
      retryReason: text(error.retry_reason, ""),
    }));
  if (errors.length === 0) return null;
  const status = numberValue(row.status_code);
  return {
    errors,
    retriedErrorCount: numberValue(
      runtime.retried_error_count,
      errors.filter((error) => error.retried).length,
    ),
    requestSucceeded: status >= 200 && status < 300 && row.stream_completed_cleanly !== false && row.downstream_disconnect !== true,
    terminalMetadataObserved: boolValue(runtime.terminal_metadata_observed),
  };
}

function kiroTimeoutPresentation(row: JsonObject): KiroTimeoutPresentation[] {
  const diagnostics = parseJsonObject(row.routing_diagnostics_json);
  const timeout = asObject(diagnostics.kiro_timeouts);
  const events = asArray(timeout.events).map(asObject).map((event) => ({
    phase: text(event.phase, "unknown"),
    reason: text(event.reason, "unknown_timeout"),
    attempt: Math.max(1, numberValue(event.attempt, 1)),
    timeoutMs: Math.max(0, numberValue(event.timeout_ms)),
    receivedOutputTokens: Math.max(0, numberValue(event.received_output_tokens)),
    attemptReceivedOutputTokens: Math.max(0, numberValue(event.attempt_received_output_tokens)),
    retryAction: text(event.retry_action, "unknown"),
  }));
  if (events.length > 0) return events;

  // Historical events predate the unified timeout chain.
  const headers = asObject(diagnostics.kiro_upstream_headers_timeout);
  const count = Math.max(0, numberValue(headers.count));
  return Array.from({ length: count }, (_, index) => ({
    phase: "response_headers",
    reason: "upstream_headers_timeout",
    attempt: index + 1,
    timeoutMs: Math.max(0, numberValue(headers.timeout_ms)),
    receivedOutputTokens: 0,
    attemptReceivedOutputTokens: 0,
    retryAction: "unknown",
  }));
}

function kiroTimeoutReasonLabel(reason: string): string {
  switch (reason) {
    case "upstream_headers_timeout": return "等待上游响应头超时";
    case "kiro_first_output_timeout": return "等待原生 Kiro 首段出站超时";
    case "stream_token_idle_timeout": return "流式 token 输出空闲超时";
    case "stream_idle_timeout": return "等待上游事件超时";
    case "stream_stalled": return "上游流停顿告警（继续等待）";
    default: return reason;
  }
}

function kiroTimeoutPhaseLabel(phase: string): string {
  switch (phase) {
    case "response_headers": return "响应头";
    case "native_dispatch": return "原生请求发起";
    case "response_first_event": return "首个 EventStream 事件";
    case "response_first_content": return "首段出站内容";
    case "response_stream": return "流式事件";
    case "response_body": return "非流式响应事件";
    case "response_stream_warning": return "流式停顿告警";
    default: return phase;
  }
}

function kiroTimeoutRetryActionLabel(action: string): string {
  switch (action) {
    case "same_account": return "同账号重试";
    case "route_failure": return "交给路由切号或终止";
    case "next_layer": return "转到下一个模型节点";
    case "downstream_retry": return "交给下游整请求重试";
    case "terminal": return "安全门阻止继续重试";
    case "waiting": return "保持连接，继续等待";
    case "retry_budget": return "按重试预算处理";
    default: return action;
  }
}

function kiroTimeoutExplanation(timeout: KiroTimeoutPresentation): string {
  const threshold = formatDuration(timeout.timeoutMs);
  if (timeout.reason === "kiro_first_output_timeout") {
    return `原生 Kiro 在 ${threshold} 内未发出首段内容，转到配置的下一个模型。`;
  }
  const wait = timeout.phase === "response_headers"
    ? `${threshold} 内未收到上游 HTTP response headers`
    : timeout.phase === "response_first_event"
      ? `${threshold} 内未收到首个完整 EventStream event`
      : `${threshold} 内未收到下一个完整上游事件`;
  return `${wait}；累计已接收约 ${timeout.receivedOutputTokens} tokens，本次尝试约 ${timeout.attemptReceivedOutputTokens} tokens。`;
}

function kiroRuntimeSourceLabel(source: string): string {
  switch (source) {
    case "modeled_error": return "Runtime 模型化错误";
    case "event_stream_error": return "EventStream error frame";
    case "event_stream_exception": return "EventStream exception frame";
    case "transport": return "传输异常";
    default: return source;
  }
}

function requestStreamSignal(row: JsonObject): RequestStreamSignal {
  let bodySeen = false;
  for (const candidate of [row.client_request_body_json, row.full_request_json]) {
    if (typeof candidate !== "string" || !candidate.trim()) continue;
    bodySeen = true;
    try {
      const parsed = JSON.parse(candidate) as JsonValue;
      if (isObject(parsed) && typeof parsed.stream === "boolean") {
        return { explicit: parsed.stream, bodySeen: true };
      }
    } catch {
      // A malformed retained body must not override concrete downstream evidence.
    }
  }
  return { explicit: undefined, bodySeen };
}

function hasTelemetryValue(value: JsonValue | undefined): boolean {
  return value !== null && value !== undefined && value !== "";
}

function streamPresentation(row: JsonObject): StreamPresentation {
  if (row.live_state === "running") return {
    shape: "实时", shapeTone: "info", outcome: "处理中", outcomeTone: "info", evidence: "等待请求结束",
  };
  const status = numberValue(row.status_code);
  const statusOk = status >= 200 && status < 300;
  const signal = requestStreamSignal(row);
  const downstreamStreamEvidence = [
    row.first_sse_write_ms,
    row.stream_completed_cleanly,
    row.downstream_disconnect,
    row.final_event_type,
    row.bytes_streamed,
  ].some(hasTelemetryValue);
  const endpoint = text(row.endpoint, "");
  const endpointRequiresStreaming = endpoint === "/mcp";
  const streaming = signal.explicit
    ?? (downstreamStreamEvidence ? true : endpointRequiresStreaming ? true : statusOk ? false : undefined);
  const shape = streaming === true ? "流式请求" : streaming === false ? "非流式请求" : "输出前失败 / 流式未知";
  const shapeTone: Tone = streaming === true ? "info" : streaming === false ? "neutral" : "warning";
  let outcome = "状态未知";
  let outcomeTone: Tone = "warning";
  if (row.error_class === "unknown_harness_with_system") {
    outcome = "网关拦截";
    outcomeTone = "danger";
  } else if (row.downstream_disconnect === true) {
    outcome = "下游连接中断";
    outcomeTone = "danger";
  } else if (row.stream_completed_cleanly === true) {
    outcome = "正常结束";
    outcomeTone = "success";
  } else if (row.stream_completed_cleanly === false) {
    outcome = "上游 / 传输中断";
    outcomeTone = "danger";
  } else if (streaming === false && statusOk) {
    outcome = "正常结束";
    outcomeTone = "success";
  } else if (streaming === true && statusOk && hasTelemetryValue(row.stream_finish_ms)) {
    outcome = "正常结束";
    outcomeTone = "success";
  } else if (streaming === true && statusOk) {
    outcome = "结束未标记";
  } else if (!statusOk && status > 0) {
    outcome = streaming === true ? "建流失败" : "异常结束";
    outcomeTone = "danger";
  }
  const evidenceParts: string[] = [];
  if (signal.explicit !== undefined) evidenceParts.push(`请求体 stream=${signal.explicit}`);
  else if (signal.bodySeen && streaming === false) evidenceParts.push("请求体未设置 stream（默认非流式）");
  else if (endpointRequiresStreaming) evidenceParts.push("MCP 流式接口");
  else if (streaming === false) evidenceParts.push("普通 HTTP 响应（未写入 SSE）");
  if (hasTelemetryValue(row.first_sse_write_ms)) evidenceParts.push("已写入首个 SSE");
  if (text(row.final_event_type, "")) evidenceParts.push(text(row.final_event_type));
  if (hasTelemetryValue(row.bytes_streamed)) evidenceParts.push(formatBytes(row.bytes_streamed));
  if (row.downstream_disconnect === true) evidenceParts.push("下游连接已断开");
  else if (row.stream_completed_cleanly === true) evidenceParts.push("流结束标记完整");
  else if (row.stream_completed_cleanly === false) evidenceParts.push("流未正常完成");
  if (hasTelemetryValue(row.stream_finish_ms)) evidenceParts.push("已记录流完成耗时");
  if (evidenceParts.length === 0) {
    evidenceParts.push(streaming === false ? "普通 HTTP 响应（未写入 SSE）" : "在首个 SSE 前结束，无法确认请求类型");
  }
  const evidence = evidenceParts.join(" · ");
  return { shape, shapeTone, outcome, outcomeTone, evidence };
}

function diagnosticBadges(row: JsonObject): UsageBadge[] {
  const diagnostics = parseJsonObject(row.routing_diagnostics_json);
  const badges: UsageBadge[] = [];
  const priority = sessionPriority(diagnostics.session_priority);
  if (priority?.promoted) badges.push({
    label: priority.label + (priority.resumed ? " · 恢复主链" : ""),
    tone: priority.resumed ? "warning" : "info", title: priority.reason,
  });
  const recovery = recoverySummary(diagnostics);
  if (recovery) badges.push(recovery);
  const physical = protocolName(diagnostics.upstream_protocol);
  if (physical) badges.push({ label: physical, tone: "info", title: "最后一次实际发送的上游协议" });
  const compaction = asObject(diagnostics.kiro_context_compaction);
  if (compaction.outcome === "compacted") badges.push({ label: compaction.sol_short_context ? "Sol 预算压缩" : "自动预算压缩", tone: "info", title: `${compactNumber(asObject(compaction.before).estimated_input_tokens)} → ${compactNumber(asObject(compaction.after).estimated_input_tokens)} 估算 tokens；无需摘要模型调用` });
  if (compaction.outcome === "cannot_fit") badges.push({ label: "预算压缩后仍超限", tone: "danger", title: "受保护内容无法缩减，返回客户端压缩错误" });
  const moderation = moderationFallback(row);
  if (moderation) badges.push({
    label: moderation.label,
    tone: moderation.role === "source" ? "warning" : "info",
    title: moderation.reviewId ? `Review ID: ${moderation.reviewId}` : "未记录 Review ID",
  });
  const handoff = liftgateDecision(diagnostics, row.error_message);
  if (handoff) badges.push({ label: handoff.label, tone: handoff.allowed && !handoff.failed ? "info" : "warning", title: handoff.detail });
  const sol = asObject(diagnostics.sol_pool_fallback);
  if (sol.terminal === true) badges.push({
    label: sol.skipped ? "Sol · 未发送" : "Sol · 末级", tone: sol.skipped ? "warning" : "info",
    title: "前序 HTTP " + text(sol.previous_status) + " · 末级模型 " + text(sol.model),
  });
  const upstreamPool = text(diagnostics.upstream_pool, "");
  if (upstreamPool === "direct_anthropic_test") badges.push({ label: "Anthropic 测试", tone: "info" });
  if (upstreamPool === "direct_anthropic") badges.push({ label: "Anthropic 直连", tone: "info" });

  const checks = contentChecks(diagnostics);
  for (const { label, tone, note } of checks) badges.push({ label, tone, title: note });
  const reviews = reviewRecords(diagnostics).map(record => reviewPresentation(row, record));
  const safeguards = asObject(diagnostics.claude_code_safeguards);
  const legacyAutoMode = asObject(diagnostics.claude_code_auto_mode);
  const ping = asObject(diagnostics.local_ping);
  if (ping.synthetic_response === true && ping.upstream_called === false) badges.push({
    label: "本地探活 · 零上游", tone: "info",
    title: `网关直接返回 ${ping.kind === "exact_ok" ? "OK" : "pong"}，没有调用审核或推理模型，不消耗账号积分。此结果仅表示网关可达。`,
  });
  const decisionGroups = decisionRuns(safeguards);
  const decisionSwitches = decisionGroups.reduce((sum, run) => sum + run.switches, 0);
  if (safeguards.synthetic_response === true || legacyAutoMode.synthetic_response === true) badges.push({ label: "Claude Code 判定 · 直接允许", tone: "warning", title: "此 Key 配置为直接允许，未调用判定模型。" });
  if (decisionGroups.length) badges.push({ label: `Auto mode · ${decisionGroups.reduce((sum, run) => sum + run.calls.length, 0)} 次尝试${decisionSwitches ? ` · ${decisionSwitches} 次换号` : ""}`, tone: decisionSwitches ? "warning" : "info", title: "判定用量已合并到本请求，详情展示账号重试链、停止原因与每次消耗。" });
  for (const review of reviews) {
    const policy = review.record.kind === "content_review" ? "内容审核" : "Kiro Guard";
    if (review.record.event && review.record.diagnostics.review_sample === true) badges.push({ label: "审核样例", tone: "info" });
    if (Object.keys(review.record.pool).length) badges.push({
      label: review.record.pool.fallback_reason ? "审核池未完成" : "审核池 · " + text(review.record.pool.model),
      tone: review.record.pool.fallback_reason ? "warning" : "info",
    });
    if (checks.length && review.eventRole === "source" && review.record.kind === "content_review") continue;
    const role = review.eventRole === "review" ? "审核调用" : "源请求";
    const result = review.failureKind
      ? `失败 · ${review.failureKind}`
      : review.policyChanged
        ? "审核期间策略已更新 → 放行"
      : review.policyOverride
        ? `${review.outcome || "allow"} → 策略强制阻断`
      : review.outcome || (review.completed ? "已完成" : "等待结论");
    badges.push({
      label: `${policy} · ${role} · ${result}`,
      tone: reviewTone(review),
      title: review.rationale || review.failureMessage,
    });
  }

  const adjustment = asObject(diagnostics.kiro_cache_adjustment);
  const multiplier = numberValue(adjustment.applied_input_growth_multiplier, Number.NaN);
  if (Number.isFinite(multiplier)) badges.push({ label: `input ×${multiplier.toFixed(3)}`, tone: "info" });
  const creditFloor = asObject(diagnostics.kiro_credit_input_floor);
  const floorTokens = numberValue(creditFloor.effective_input_floor_tokens);
  if (floorTokens > 0) badges.push({ label: `积分保底 ${compactNumber(floorTokens)} input${creditFloor.growth_limit_bypassed === true ? " · 高频小请求不限倍率" : creditFloor.growth_limit_applied === true ? " · 倍率封顶" : ""}`, tone: "info", title: `计费估算；${text(creditFloor.reference, "")}` });

  const catalog = nativeCatalogDecision(diagnostics);
  if (catalog?.substitute) badges.push({
    label: "Kiro 备选型号", tone: "info",
    title: `${catalog.accounts} 个账号支持 ${catalog.selected} · ${catalog.requested} 预查未匹配`,
  });
  const refusal = refusalBadge(row);
  if (refusal) badges.push({label: refusal, tone: "warning", title: "Kiro 回执和后续调度见请求详情"});
  const fallback = kiroSwitchPlan(diagnostics);
  if (boolValue(fallback.triggered) || text(fallback.result, "") !== "") {
    const source = text(fallback.source_model, "?");
    const target = text(fallback.target_model, "?");
    const switches = Array.isArray(fallback.switches) ? fallback.switches.map(asObject) : [];
    const chain = switches.length ? [text(switches[0].from), ...switches.map(step => text(step.to))].join(" → ") : "";
    const skipped = switches.filter(step => step.sent_upstream === false).length;
    const label = skipped ? `已换 ${switches.length - skipped} · 未发 ${skipped}` : `同号换模型 ×${switches.length}`;
    badges.push({ label: chain ? label : `Fallback ${source} → ${target}`, tone: "warning", title: chain || text(fallback.result) });
  }
  const timeouts = kiroTimeoutPresentation(row);
  if (timeouts.length > 0) {
    const warnings = timeouts.filter(isKiroStallWarning).length;
    const maxReceivedTokens = Math.max(...timeouts.map((timeout) => timeout.receivedOutputTokens));
    const reasons = [...new Set(timeouts.map((timeout) => kiroTimeoutReasonLabel(timeout.reason)))];
    badges.push({
      label: `AWS Bedrock 超时 ×${timeouts.length - warnings} · 停顿告警 ×${warnings} · 已收约 ${maxReceivedTokens} tokens`,
      tone: "warning",
      title: reasons.join("；"),
    });
  }
  const runtime = kiroRuntimePresentation(row);
  if (runtime) {
    const recovered = runtime.requestSucceeded
      && runtime.retriedErrorCount === runtime.errors.length;
    const codes = runtime.errors.map((error) => error.code).join("；");
    badges.push({
      label: recovered
        ? `AWS Bedrock 异常 ×${runtime.errors.length} · 重试后成功`
        : `AWS Bedrock 异常 ×${runtime.errors.length} · 未恢复`,
      tone: recovered ? "warning" : "danger",
      title: codes,
    });
  }
  return badges;
}


function rowBadges(row: JsonObject): UsageBadge[] {
  const badges: UsageBadge[] = [];
  if (row.live_state === "running") return [{ label: "处理中", tone: "info", title: "请求尚未结束" }];
  if (row.live_state === "completed") badges.push({ label: "实时摘要", tone: "info", title: "请求已结束，等待与入库记录合并" });
  const diagnostics = parseJsonObject(row.routing_diagnostics_json);
  const chainRole = requestChainRole(row);
  if (chainRole) badges.push({ label: chainRole, tone: "info", title: asObject(diagnostics.request_chain).record_kind === "request" ?
    "HTTP 显示客户端最终结果，展开可查看按顺序排列的尝试和内部回执" : "HTTP 显示本次尝试，展开可查看整条请求的最终结果" });
  const status = numberValue(row.status_code);
  const incomplete = row.stream_completed_cleanly === false || row.downstream_disconnect === true;
  badges.push({ label: `HTTP ${status || "—"}${incomplete && status >= 200 && status < 300 ? " · 流未完成" : ""}`, tone: incomplete ? "warning" : status >= 200 && status < 300 ? "success" : "danger" });
  const errorClass = text(row.error_class, "");
  if (errorClass === "unknown_harness_with_system") {
    badges.push({ label: "未调用上游", tone: "neutral", title: errorClass });
    return badges;
  }
  const route = denialRoute(row, diagnostics);
  if (route) badges.push({ label: route.label, tone: route.tone, title: route.source + " · " + route.reason });
  if (errorClass) badges.push({ label: errorClass, tone: "danger" });
  // New decisions have a dedicated scope badge. Only old records need
  // the standalone historical flag, which says nothing about current access.
  if (boolValue(row.session_blocked) && !asObject(diagnostics.content_review).review_block_scope
      && asObject(diagnostics.content_screening).state !== "existing_ban") {
    badges.push({ label: "当时已封禁会话", tone: "danger" });
  }
  if (boolValue(row.usage_missing) && !continuationUsage(row, diagnostics)) badges.push({ label: "Token usage 缺失", tone: "warning" });
  if (boolValue(row.credit_usage_missing)) badges.push({ label: "Credit 缺失", tone: "warning" });
  const retries = numberValue(row.same_account_retry_count);
  if (retries > 0) {
    const reasons = Array.isArray(row.same_account_retry_reasons) ? row.same_account_retry_reasons.map((item) => text(item)).join("；") : "";
    badges.push({ label: `同号重试 ×${retries} · ${formatDuration(row.same_account_retry_delay_ms)}`, tone: "warning", title: reasons });
  }
  const failovers = numberValue(row.quota_failover_count);
  if (failovers > 0) badges.push({ label: `Failover ×${failovers}`, tone: "warning" });
  const imageCount = numberValue(row.response_image_count ?? row.image_count);
  if (imageCount > 0) badges.push({ label: `${imageCount} images`, tone: "info" });
  return [...badges, ...diagnosticBadges(row)];
}

function CopyBlock(props: { title: string; value: JsonValue | undefined; className?: string }) {
  const [copied, setCopied] = useState(false);
  const [expanded, setExpanded] = useState(false);
  const raw = useMemo(() => rawPayload(props.value), [props.value]);
  const isLarge = raw.length > PAYLOAD_PREVIEW_CHARACTERS;
  const value = useMemo(() => {
    if (isLarge && !expanded) {
      return `${raw.slice(0, PAYLOAD_PREVIEW_CHARACTERS)}\n\n… 已折叠，点击“查看全部”显示完整内容`;
    }
    return pretty(props.value);
  }, [expanded, isLarge, props.value, raw]);

  return (
    <section className={`console-payload ${props.className ?? ""}`}>
      <div className="console-payload-head">
        <h4>{props.title}</h4>
        <div className="console-payload-actions">
          {isLarge ? (
            <button type="button" className="ghost console-payload-toggle" onClick={() => setExpanded((current) => !current)}>
              {expanded ? "收起" : `查看全部 · ${formatBytes(raw.length)}`}
            </button>
          ) : null}
          <button
            type="button"
            className="icon-btn ghost"
            title={`复制${props.title}`}
            onClick={() => {
              void navigator.clipboard.writeText(pretty(props.value)).then(() => {
                setCopied(true);
                window.setTimeout(() => setCopied(false), 1_200);
              });
            }}
          >
            {copied ? <Check size={14} /> : <Copy size={14} />}
          </button>
        </div>
      </div>
      <pre>{value}</pre>
    </section>
  );
}

function RawEventInspector(props: { detail: JsonObject }) {
  const [open, setOpen] = useState(false);
  return (
    <details className="console-usage-raw" onToggle={(event) => setOpen(event.currentTarget.open)}>
      <summary>{props.detail.payload_deferred ? "当前事件字段（未加载原文）" : "完整服务端事件字段"}</summary>
      {open ? <JsonInspector value={props.detail} title={props.detail.payload_deferred ? "当前事件数据（只读）" : "完整事件数据（只读）"} /> : null}
    </details>
  );
}

function TimingBreakdown(props: { detail: JsonObject }) {
  const total = Math.max(1, numberValue(props.detail.latency_ms));
  const diagnostics = parseJsonObject(props.detail.routing_diagnostics_json);
  const phases = asObject(diagnostics.timing_phases_ms);
  const progress = asObject(diagnostics.kiro_stream_progress);
  const upstream = asObject(progress.upstream);
  const downstream = asObject(progress.downstream);
  const runtime = asObject(diagnostics.kiro_runtime_response);
  const contentKindLabels: Record<string, string> = { thinking: "推理摘要", text: "正文", tool: "工具声明", tool_input: "工具参数" };
  const gapAfter = contentKindLabels[text(upstream.max_content_gap_after, "")];
  const rows: Array<{ label: string; value: unknown; emphasis?: "first" | "total" }> = [
    { label: "整体延迟", value: props.detail.latency_ms, emphasis: "total" },
    { label: "用量容量等待", value: phases.usage_admission_wait },
    { label: "调度等待", value: props.detail.routing_wait_ms },
    { label: "候选账号解析", value: props.detail.route_resolve_ms },
    { label: "Snapshot 加载", value: props.detail.route_snapshot_ms },
    { label: "账号 View 加载", value: props.detail.route_account_views_ms },
    { label: "RPM 归一化", value: props.detail.rpm_normalize_ms },
    { label: "上游响应头", value: props.detail.upstream_headers_ms },
    { label: "响应头后 Body", value: props.detail.post_headers_body_ms },
    { label: "读取请求 Body", value: props.detail.request_body_read_ms },
    { label: "JSON 解析", value: props.detail.request_json_parse_ms },
    { label: "Handler 前置", value: props.detail.pre_handler_ms },
    { label: "出站首段 SSE", value: props.detail.first_sse_write_ms, emphasis: "first" },
    ...(Object.keys(progress).length > 0 ? [
      { label: "Kiro 转换首段内容", value: downstream.first_content_ms },
      { label: "Kiro 转换首段推理摘要", value: downstream.first_thinking_ms },
      { label: "Kiro 转换首段正文", value: downstream.first_text_ms },
      { label: "Kiro 转换首个工具调用", value: downstream.first_tool_ms },
      { label: "Kiro 转换首段工具参数", value: downstream.first_tool_input_ms },
      { label: "上游首段推理", value: upstream.first_thinking_ms },
      { label: "上游最长内容间隔", value: upstream.max_content_gap_ms },
      { label: "Kiro 转换最长内容间隔", value: downstream.max_content_gap_ms },
      { label: "上游末段内容后等待", value: upstream.trailing_wait_ms },
    ] : []),
    { label: "流完成", value: props.detail.stream_finish_ms },
    { label: "其他耗时", value: props.detail.other_latency_ms },
  ];
  return (
    <section className="console-usage-section">
      <div className="console-section-head"><h3>延迟分解</h3></div>
      <p>出站首段 SSE 取自网关向客户端转发时的计时。Kiro 转换计时来自原生账号尝试，也会保留被 fallback 替换的尝试。</p>
      {gapAfter ? <p>上游最长内容间隔出现在{gapAfter}之后。此处为网关观测时间，也可能受下游接收速度影响。</p> : null}
      {typeof runtime.estimated_native_reasoning_tokens === "number" ? <p>原生推理约 {compactNumber(runtime.estimated_native_reasoning_tokens)} tokens（本地估算），摘要{runtime.thinking_visible === true ? "可见" : "隐藏"}。</p> : null}
      <div className="console-timing-list">
        {rows.map((row) => {
          const value = typeof row.value === "number" && Number.isFinite(row.value) ? Math.max(0, row.value) : null;
          return (
            <div key={row.label}>
              <span>{row.label}</span>
              <div><i style={{ width: `${value === null ? 0 : Math.max(1.5, Math.min(100, value / total * 100))}%` }} /></div>
              <LatencyValue value={row.value} kind={row.emphasis ?? "phase"} />
            </div>
          );
        })}
      </div>
    </section>
  );
}

const CURSOR_REQUEST_PHASE_LABELS: Record<string, string> = {
  first_visible_output_elapsed_ms: "首段正文 / 工具（从请求开始）",
  authenticate: "Key 鉴权",
  route_snapshot: "本地路由 Snapshot",
  usage_admission_wait: "用量容量等待",
  key_limit_admit: "Key 并发准入",
  request_body_read: "读取请求 Body",
  request_json_parse: "JSON 解析",
  moderation: "内容审核",
  pre_handler_total: "Handler 前累计",
  provider_selection: "Provider 选择",
  model_resolution: "模型解析",
  account_selection: "账号选择",
  upstream_headers_wait: "等待上游响应头",
  response_first_write: "首个下游输出",
  response_finish: "完成剩余响应",
};

const CURSOR_REQUEST_PHASE_ORDER = Object.keys(CURSOR_REQUEST_PHASE_LABELS);

function CursorRequestChainBreakdown(props: { detail: JsonObject; diagnostics: JsonObject }) {
  if (!["cursor-agent-run", "grok-build-responses", "opencode-system-one"].includes(text(props.diagnostics.protocol, ""))) return null;
  const phases = asObject(props.diagnostics.timing_phases_ms);
  const keys = [
    ...CURSOR_REQUEST_PHASE_ORDER.filter((key) => typeof phases[key] === "number" && Number.isFinite(phases[key])),
    ...Object.keys(phases)
      .filter((key) => !CURSOR_REQUEST_PHASE_ORDER.includes(key) && typeof phases[key] === "number" && Number.isFinite(phases[key]))
      .sort(),
  ];
  if (keys.length === 0) return null;
  const total = Math.max(1, numberValue(props.detail.latency_ms));
  return (
    <section className="console-usage-section">
      <div className="console-section-head"><h3>{props.detail.provider_type === "opencode" ? "OpenCode 请求链路" : "Cursor / Grok 请求链路"}</h3></div>
      <p className="console-muted">{props.detail.provider_type === "opencode" ? "展示鉴权、路由、账号准入及响应阶段的已记录耗时；审核关联校验可能查询共享配置。" : "从本地鉴权、Snapshot 路由、账号准入到上游首包和下游完成的逐段耗时；全程不查询请求路径上的 PostgreSQL 或 Valkey。"}</p>
      <div className="console-timing-list series-olive">
        {keys.map((key) => {
          const value = Math.max(0, numberValue(phases[key]));
          return (
            <div key={key}>
              <span>{CURSOR_REQUEST_PHASE_LABELS[key] ?? key}</span>
              <div><i style={{ width: `${Math.max(1.5, Math.min(100, value / total * 100))}%` }} /></div>
              <LatencyValue value={value} kind="phase" />
            </div>
          );
        })}
      </div>
    </section>
  );
}

function RouteResolveBreakdown(props: { detail: JsonObject; diagnostics: JsonObject }) {
  const kiro = asObject(props.diagnostics.kiro_route_resolve);
  const isKiro = hasTelemetryValue(kiro.total_ms) || hasTelemetryValue(kiro.account_view_selected_count);
  if (!isKiro) return null;
  const resolve = kiro;
  const totalMs = props.detail.route_resolve_ms ?? resolve.total_ms;
  const total = Math.max(1, numberValue(totalMs));
  const rows: Array<{ label: string; value: unknown }> = [
    { label: "候选解析合计", value: totalMs },
    { label: "Snapshot GET", value: resolve.snapshot_cache_get_ms },
    { label: "Snapshot Postgres 重建", value: resolve.snapshot_rebuild_ms },
    { label: "Snapshot Valkey 写入", value: resolve.snapshot_cache_set_ms },
    { label: "Snapshot 合并等待", value: resolve.snapshot_coalesce_wait_ms },
    { label: "账号 View MGET", value: resolve.account_view_mget_ms },
    { label: "账号 View Postgres", value: resolve.account_view_postgres_ms },
    { label: "账号 View Valkey 写入", value: resolve.account_view_cache_write_ms },
    { label: "账号 View 合并等待", value: resolve.account_view_coalesce_wait_ms },
    { label: "调度兜底 SQL", value: resolve.route_fallback_ms },
    { label: "过滤组装", value: resolve.filter_build_ms },
    { label: "RPM 归一化", value: props.detail.rpm_normalize_ms },
  ].filter((row) => typeof row.value === "number" && Number.isFinite(row.value));
  const layerRows = asArray(resolve.layers).filter(isObject);
  const passes = asArray(resolve.passes).filter(isObject);
  const flags = [
    typeof resolve.terminal_layer === "string" && resolve.terminal_layer
      ? { label: "终止层", value: resolve.terminal_layer, tone: resolve.terminal_layer === "postgres" ? "warning" as Tone : resolve.terminal_layer === "valkey" ? "info" as Tone : "success" as Tone }
      : null,
    typeof resolve.source === "string" && resolve.source
      ? { label: "来源", value: resolve.source, tone: resolve.source === "local_memory" ? "success" as Tone : "warning" as Tone }
      : null,
    presentCount("routing_epoch", resolve.routing_epoch),
    presentCount("replica 滞后 ms", resolve.routing_lag_ms, numberValue(resolve.routing_lag_ms) > 180_000 ? "warning" : "success"),
    presentFlag("Snapshot 缓存命中", resolve.snapshot_cache_hit, { true: "success", false: "warning" }),
    presentFlag("Snapshot 合并命中", resolve.snapshot_coalesced, { true: "success" }),
    presentCount("Snapshot 选中账号数", resolve.account_view_selected_count),
    presentCount("View 缓存缺失数", resolve.account_view_missing_count, numberValue(resolve.account_view_missing_count) > 0 ? "warning" : "success"),
    presentFlag("View 合并命中", resolve.account_view_coalesced, { true: "success" }),
    presentFlag("View 全量回填", resolve.account_view_fill_all, { true: "warning" }),
    presentCount("View 实际加载数", resolve.account_view_loaded_count),
    presentFlag("走了兜底策略", resolve.route_fallback, { true: "warning", false: "success" }),
    typeof resolve.route_fallback_reason === "string" && resolve.route_fallback_reason
      ? { label: "兜底原因", value: resolve.route_fallback_reason }
      : null,
    presentCount("兜底账号数", resolve.route_fallback_account_count),
    presentCount("可调度候选数", resolve.candidate_count),
  ].filter((item): item is { label: string; value: string; tone?: Tone } => item != null);
  return (
    <section className="console-usage-section">
      <div className="console-section-head"><h3>候选账号加载分解</h3></div>
      <p className="console-muted">
        候选加载路径，不是调度排队。API 进程走进程内 replica；`layers` / 终止层表示这次 miss 停在 local_memory、valkey 还是 postgres。调度等待仍看「调度等待」。
      </p>
      {flags.length > 0 ? <KeyValueGrid items={flags} /> : null}
      {passes.length > 1 ? (
        <div className="usage-dispatch-passes">
          {passes.map((pass, index) => {
            const trace = dispatchTraceFromResolve(pass);
            return trace ? (
              <div key={`dispatch-pass-${index}`}>
                <span>Pass {index + 1}</span>
                <Pill tone={trace.tone}>{trace.terminalLabel}</Pill>
                <strong>{trace.path}</strong>
                <b>{formatMicroseconds(pass.total_us ?? trace.totalUs)}</b>
              </div>
            ) : null;
          })}
        </div>
      ) : null}
      {layerRows.length > 0 ? (
        <div className="console-timing-list series-slate">
          {layerRows.map((layer, index) => {
            const us = microseconds(layer);
            const ms = us / 1_000;
            return (
              <div key={`${text(layer.layer)}-${index}`}>
                <span>{text(layer.layer)}</span>
                <div><i style={{ width: `${Math.max(1.5, Math.min(100, ms / total * 100))}%` }} /></div>
                <span>
                  <Pill tone={boolValue(layer.hit) ? "success" : "warning"}>{boolValue(layer.hit) ? "hit" : "miss"}</Pill>
                  {" "}
                  {formatMicroseconds(us)}
                </span>
              </div>
            );
          })}
        </div>
      ) : null}
      <div className="console-timing-list">
        {rows.map((row) => {
          const value = typeof row.value === "number" && Number.isFinite(row.value) ? Math.max(0, row.value) : null;
          return (
            <div key={row.label}>
              <span>{row.label}</span>
              <div><i style={{ width: `${value === null ? 0 : Math.max(1.5, Math.min(100, value / total * 100))}%` }} /></div>
              <LatencyValue value={row.value} kind="phase" />
            </div>
          );
        })}
      </div>
    </section>
  );
}

function presentFlag(
  label: string,
  value: unknown,
  tones: { true?: Tone; false?: Tone },
): { label: string; value: string; tone?: Tone } | null {
  if (typeof value !== "boolean") return null;
  return { label, value: value ? "是" : "否", tone: value ? tones.true : tones.false };
}

function presentCount(
  label: string,
  value: unknown,
  tone?: Tone,
): { label: string; value: string; tone?: Tone } | null {
  if (typeof value !== "number" || !Number.isFinite(value)) return null;
  return { label, value: compactNumber(value), tone };
}

function DetailSection(props: { title: string; children: ReactNode }) {
  return (
    <section className="console-usage-section">
      <div className="console-section-head"><h3>{props.title}</h3></div>
      {props.children}
    </section>
  );
}

function ScreeningDetail({ diagnostics, onOpen }: { diagnostics: JsonObject; onOpen: (id: string) => void }) {
  const checks = contentChecks(diagnostics);
  const receipts = reviewReceipts(diagnostics);
  if (!checks.length && !receipts.length) return null;
  const time = (v?: number) => v == null ? "" : v < 1 ? "<1 ms" : formatDuration(v);
  return <DetailSection title="审核路径">
    <div className="console-screening">
      {checks.map((check, index) => <div key={index} className="console-screening-check">
        <Pill tone={check.tone}>{check.label}</Pill>
        <span>{check.note}</span>
        <small>{[check.scanMs != null ? "筛查 " + time(check.scanMs) : "", check.model,
          check.reviewMs != null ? "复核 " + time(check.reviewMs) : ""].filter(Boolean).join(" · ")}</small>
      </div>)}
      {receipts.length > 0 && <details>
        <summary>{receipts.length} 条审核回执 · 已归入本次请求</summary>
        {receipts.map(link => <div key={link.id}>
          <div className="console-screening-check">
          <span>{link.label}{link.model ? " · " + link.model : ""}</span>
          {link.skipped ? <Pill tone="warning">本地跳过 · 未发送</Pill>
            : link.status != null && <Pill tone={link.status >= 400 ? "warning" : "neutral"}>复审 HTTP {link.status}</Pill>}
          <button type="button" className="ghost" onClick={() => onOpen(link.id)}>查看回执</button>
          </div>
          {link.skipped && <p className="console-muted">{link.skipped}</p>}
          {link.trace && <UsageProtocolTimeline diagnostics={{ ...link.trace, protocol_attempts_omitted: link.trace.earlier_sends }} />}
        </div>)}
      </details>}
    </div>
  </DetailSection>;
}

function ReviewDetail(props: { review: ReviewPresentation; onOpen: (id: string) => void }) {
  const review = props.review;
  const tone = reviewTone(review);
  const policy = review.record.kind === "content_review" ? "内容合规审核" : "Kiro Thinking Guard";
  const recordRole = review.eventRole === "review" ? "Review 模型调用" : "触发审核的源请求";
  const result = review.failureKind
    ? "审核调用失败"
    : review.policyChanged
      ? "策略已更新，旧结论未执行"
    : review.policyOverride
      ? "策略强制阻断"
    : review.completed
      ? reviewOutcomeLabel(review.outcome)
      : "审核未完成";
  const cachePercent = review.inputTokens > 0 ? review.cachedInputTokens / review.inputTokens * 100 : 0;
  const decisionTone: Tone = review.action === "allow"
    ? "success"
    : review.action === "block" || review.action === "refuse_hidden_prompt"
      ? "danger"
      : review.action
        ? "info"
        : "warning";

  return (
    <section className={`console-usage-section console-review-detail ${tone}`}>
      <div className="console-review-detail-head">
        <div>
          <span>STRUCTURED REVIEW</span>
          <h3>{policy}</h3>
          <p>{recordRole} · {review.failureKind ? "审核调用失败，未得到模型判定。请检查失败原因与实际响应。" : "关键词只负责召回，最终动作由结构化审核结论决定。"}</p>
        </div>
        <Pill tone={tone}>{result}</Pill>
      </div>

      <UsageReviewPath record={review.record} onOpen={props.onOpen} />
      <div className="console-review-flow" aria-label="Review 审查链">
        <span className="done"><i>1</i><b>{review.record.diagnostics.review_sample ? "固定样例" : "关键词召回"}</b><small>{review.keywords.length > 0 ? review.keywords.join("、") : review.record.diagnostics.review_sample ? "独立验证" : "已由策略召回"}</small></span>
        <span className={review.attempted ? "done" : "pending"}><i>2</i><b>模型审核</b><small>{review.model || "等待 Review 模型"}</small></span>
        <span className={review.completed ? "done" : review.failureKind ? "failed" : "pending"}><i>3</i><b>结构化结论</b><small>{review.failureKind || reviewOutcomeLabel(review.outcome)}</small></span>
        <span className={review.action === "block" || review.action === "refuse_hidden_prompt" || review.action === "return_error" ? "failed" : review.action ? "done" : "pending"}><i>4</i><b>执行动作</b><small>{reviewActionLabel(review)}</small></span>
      </div>

      <KeyValueGrid items={[
        { label: "记录类型", value: recordRole },
        { label: "Review ID", value: review.reviewId || "—" },
        { label: "Source Key ID", value: review.sourceKeyId || "—" },
        { label: "根 Session ID", value: review.sessionId || "—" },
        { label: "父 Thread ID", value: review.parentThreadId || "—" },
        { label: "Review Thread ID", value: review.reviewerThreadId || "—" },
        { label: "Review 模型", value: review.model || "—" },
        { label: "命中关键词", value: review.keywords.join("、") || "—" },
        { label: "命中分类", value: review.categories.join("、") || "—" },
        { label: "选中选项", value: reviewOutcomeLabel(review.outcome), tone: decisionTone },
        { label: "风险等级", value: reviewRiskLabel(review.riskLevel), tone: review.riskLevel === "high" || review.riskLevel === "critical" ? "danger" : review.riskLevel ? "success" : "neutral" },
        ...([]),
        { label: "执行动作", value: reviewActionLabel(review), tone: decisionTone },
        ...(review.httpStatus === undefined ? [] : [
          { label: "审核 HTTP 状态", value: String(review.httpStatus), tone: "warning" as Tone },
          { label: "Retry-After", value: review.retryAfter || "—" },
        ]),
        { label: "审核耗时", value: review.latencyMs === undefined ? "—" : formatDuration(review.latencyMs) },
        { label: "上游请求", value: review.upstreamAllowed === undefined ? "—" : review.upstreamAllowed ? "已放行" : "未放行", tone: review.upstreamAllowed === undefined ? "neutral" : review.upstreamAllowed ? "success" : "warning" },
        { label: "合成响应", value: review.syntheticResponse ? "是" : "否", tone: review.syntheticResponse ? "info" : "neutral" },
        { label: "Prompt cache key", value: review.promptCacheKey || "—" },
        { label: "Review 缓存命中", value: review.eventRole === "review" ? `${compactNumber(review.cachedInputTokens)} / ${compactNumber(review.inputTokens)} input · ${cachePercent.toFixed(1)}%` : "查看关联 Review 调用", tone: review.cachedInputTokens > 0 ? "success" : "neutral" },
      ]} />

      {review.rationale ? <div className="console-review-rationale"><strong>判断理由</strong><p>{review.rationale}</p></div> : null}
      {review.failureKind || review.failureMessage ? (
        <div className="console-review-failure"><strong>{review.failureKind || "review_failed"}</strong><span>{review.failureMessage || "Review 未返回可用的结构化结论。"}</span></div>
      ) : null}
      {review.matchedContext ? <CopyBlock title="关键词命中上下文" value={review.matchedContext} /> : null}
      {review.transcript ? <CopyBlock title="筛选并截断后的送审内容" value={review.transcript} /> : null}
    </section>
  );
}

function KiroRuntimeErrorDetail(props: { runtime: KiroRuntimePresentation }) {
  const { runtime } = props;
  const recovered = runtime.requestSucceeded
    && runtime.retriedErrorCount === runtime.errors.length;
  const downstreamRetryCount = runtime.errors.filter((error) => !error.retried && error.retryable).length;
  return (
    <section className={`console-usage-section console-kiro-runtime-errors ${recovered || downstreamRetryCount > 0 ? "recovered" : "terminal"}`}>
      <div className="console-kiro-runtime-errors-head">
        <div>
          <span>AWS BEDROCK ERROR CHAIN</span>
          <h3>AWS Bedrock 上游错误与异常</h3>
          <p>按实际尝试顺序展示 Runtime 事件和传输错误；{runtime.terminalMetadataObserved ? "最终响应已正常结束。" : "最终响应未观察到完整结束标记。"}</p>
        </div>
        <Pill tone={recovered || downstreamRetryCount > 0 ? "warning" : "danger"}>
          {recovered
            ? `${runtime.retriedErrorCount} 次重试后成功`
            : downstreamRetryCount > 0
              ? `${downstreamRetryCount} 次交给下游重试`
              : `${runtime.errors.length - runtime.retriedErrorCount} 次未重试 / 终止`}
        </Pill>
      </div>

      <div className="console-kiro-runtime-error-list">
        {runtime.errors.map((error, index) => (
          <article key={`${error.attempt}-${error.code}-${index}`} className={error.retried || error.retryable ? "recovered" : "terminal"}>
            <div className="console-kiro-runtime-error-marker" aria-hidden="true"><span>{error.attempt}</span></div>
            <div className="console-kiro-runtime-error-body">
              <header>
                <div>
                  <strong className="mono">{error.code}</strong>
                  <span>{kiroRuntimeSourceLabel(error.source)}</span>
                </div>
                <Pill tone={error.retried || error.retryable ? "warning" : "danger"}>
                  {error.retried ? "已重试" : error.retryable ? "下游可重试" : "终止"}
                </Pill>
              </header>
              <p>{error.message}</p>
              <footer>
                <span>第 {error.attempt} 次请求</span>
                {error.model ? <span className="mono">{error.model}</span> : null}
                <span>{error.retryable ? "协议允许重试" : "协议不可重试"}</span>
                {error.retryAfterMilliseconds === undefined ? null : <span>Retry-After {formatDuration(error.retryAfterMilliseconds)}</span>}
                {error.timeoutMs === undefined ? null : <span>超时阈值 {formatDuration(error.timeoutMs)}</span>}
                {error.receivedOutputTokens === undefined ? null : <span>已收约 {error.receivedOutputTokens} tokens</span>}
                {error.attemptReceivedOutputTokens === undefined ? null : <span>本次约 {error.attemptReceivedOutputTokens} tokens</span>}
                {error.retryReason ? <span className="mono">{error.retryReason}</span> : null}
              </footer>
            </div>
          </article>
        ))}
      </div>
    </section>
  );
}

function KiroTimeoutDetail(props: { timeouts: KiroTimeoutPresentation[] }) {
  return (
    <section className="console-usage-section console-kiro-runtime-errors recovered">
      <div className="console-kiro-runtime-errors-head">
        <div>
          <span>AWS BEDROCK TIMEOUT RETRY CHAIN</span>
          <h3>AWS Bedrock 停顿、超时与重试</h3>
          <p>停顿告警会继续等待，不代表请求失败或触发重试。下方逐次展示阈值和实际动作。</p>
        </div>
        <Pill tone="warning">{props.timeouts.filter((event) => !isKiroStallWarning(event)).length} 次超时 · {props.timeouts.filter(isKiroStallWarning).length} 次告警</Pill>
      </div>
      <div className="console-kiro-runtime-error-list">
        {props.timeouts.map((timeout, index) => (
          <article key={`${timeout.phase}-${timeout.attempt}-${index}`} className={timeout.retryAction === "terminal" ? "terminal" : "recovered"}>
            <div className="console-kiro-runtime-error-marker" aria-hidden="true"><span>{timeout.attempt}</span></div>
            <div className="console-kiro-runtime-error-body">
              <header>
                <div>
                  <strong>{kiroTimeoutReasonLabel(timeout.reason)}</strong>
                  <span>{kiroTimeoutPhaseLabel(timeout.phase)}</span>
                </div>
                <Pill tone={timeout.retryAction === "terminal" ? "danger" : "warning"}>
                  {kiroTimeoutRetryActionLabel(timeout.retryAction)}
                </Pill>
              </header>
              <p>{kiroTimeoutExplanation(timeout)}</p>
              <footer>
                <span>第 {timeout.attempt} 次请求</span>
                <span>阈值 {formatDuration(timeout.timeoutMs)}</span>
                <span className="mono">{timeout.reason}</span>
              </footer>
            </div>
          </article>
        ))}
      </div>
    </section>
  );
}

// A route inspection and a raw download have different lifetimes. A slow
// body must never replace another event, including after cancel + retry.
function useUsagePayload(summary: JsonObject) {
  const [loaded, setLoaded] = useState<JsonObject | null>(null);
  const [busy, setBusy] = useState(false);
  const [failed, setFailed] = useState(false);
  const pending = useRef<AbortController | null>(null);
  const release = () => {
    pending.current?.abort();
    pending.current = null;
    setBusy(false);
    setLoaded(null);
    setFailed(false);
  };
  useEffect(() => {
    release();
    return () => {
      pending.current?.abort();
      pending.current = null;
    };
  }, [summary]);

  async function load() {
    if (pending.current || summary.payload_deferred !== true) return;
    const controller = new AbortController();
    pending.current = controller;
    setBusy(true);
    setFailed(false);
    try {
      const full = await gatewayApi.usageFullDetail(text(summary.id, ""), controller.signal);
      if (controller.signal.aborted) return;
      if (full.id !== summary.id || full.payload_deferred === true) throw new Error("Usage 记录不匹配");
      setLoaded(full);
    } catch {
      if (!controller.signal.aborted) setFailed(true);
    } finally {
      if (pending.current === controller) {
        pending.current = null;
        setBusy(false);
      }
    }
  }
  return { loaded, busy, failed, load, release };
}

function UsageDetail(props: {
  detail: JsonObject;
  loading: boolean;
  onClose: () => void;
  onOpenEvent: (id: string) => void;
  onHarness: (scope: HarnessScope) => void;
}) {
  const payload = useUsagePayload(props.detail);
  const payloadSection = useRef<HTMLDivElement>(null);
  const detail = useMemo<JsonObject>(() => payload.loaded && props.detail.liftgate_usage
    ? { ...payload.loaded, liftgate_usage: props.detail.liftgate_usage }
    : payload.loaded ?? props.detail, [payload.loaded, props.detail]);
  const model = modelPresentation(detail);
  const status = numberValue(detail.status_code);
  const badges = rowBadges(detail);
  if (props.loading) {
    return (
      <div className="console-usage-detail">
        <header className="console-usage-detail-head">
          <div>
            <span className="console-eyebrow">REQUEST INSPECTOR</span>
            <h2>{text(detail.key_name)} · {model.requested || "—"}</h2>
            <p className="mono">{text(detail.id)}</p>
          </div>
          <button type="button" className="icon-btn ghost" aria-label="关闭详情" title="关闭详情" onClick={props.onClose}><X size={16} /></button>
        </header>
        <div className="console-usage-badges">{badges.map((badge, index) => <Pill key={`${badge.label}-${index}`} tone={badge.tone}><span title={badge.title}>{badge.label}</span></Pill>)}</div>
        <div className="console-detail-loading"><LoaderCircle size={20} className="spin" /><strong>正在加载请求链</strong></div>
      </div>
    );
  }
  const deniedHarness = detail.error_class === "unknown_harness_with_system";
  const diagnostics = withNativeUsage(parseJsonObject(detail.routing_diagnostics_json), detail.liftgate_usage);
  const localSkip = kiroHistorySkip(diagnostics) || kiroToolPolicy(diagnostics)?.skipped;
  const errorSummary = deniedHarness ? "" : kiroHistorySkip(diagnostics) ? "网关命中拒答历史保护，已跳过 Kiro 推理。" : localSkip ? "工具无法安全转换，已跳过 Kiro 主池。" : bedrockErrorText(
    detail.error_message,
    text(detail.error_class, bedrockErrorText(detail.error_body)),
  );
  const tps = numberValue(detail.latency_ms) > 0 && numberValue(detail.output_tokens) > 0
    ? numberValue(detail.output_tokens) / (numberValue(detail.latency_ms) / 1_000)
    : 0;
  const stream = streamPresentation(detail);
  const probe = asObject(diagnostics.local_ping);
  const localPing = probe.synthetic_response === true && probe.upstream_called === false;
  const inputTokens = numberValue(detail.input_uncached_tokens) + numberValue(detail.input_cached_tokens);
  const cursorTokens = cursorUsageTokens(detail);
  const continuation = !cursorTokens && continuationUsage(detail, diagnostics);
  const timeouts = kiroTimeoutPresentation(detail);
  const headerTimeouts = timeouts.filter((timeout) => timeout.reason === "upstream_headers_timeout");
  const latestHeaderTimeout = headerTimeouts[headerTimeouts.length - 1];
  const reviews = reviewRecords(diagnostics).map(record => reviewPresentation(detail, record));
  const nativeReviews = asArray(diagnostics.review_kiro_attempts).filter(isObject);
  const reviewAttempts = [asObject(diagnostics.review_opencode_attempt),
    ...(nativeReviews.length ? nativeReviews : [asObject(diagnostics.review_kiro_attempt)])]
    .filter((attempt) => Object.keys(attempt).length > 0);
  const transportAttempts = asArray(diagnostics.transport_attempts).filter(isObject);
  const reviewLink = transportAttempts.find((attempt) => attempt.kind === "review_link");
  const accountAttempts = transportAttempts.filter((attempt) => attempt.kind !== "review_link");
  const safeguards = asObject(diagnostics.claude_code_safeguards);
  const webSearch = asObject(asObject(diagnostics.responses_adaptation).web_search);
  const reasoningAdaptation = asObject(asObject(diagnostics.responses_adaptation).reasoning_effort);
  const originalBudget = asObject(reasoningAdaptation.requested).budget_tokens;
  const runtime = kiroRuntimePresentation(detail);
  const fallback = moderationFallback(detail);
  const originalId = originalUsageId(detail);
  const snapshotOnly = detail.live_snapshot === true || detail.recent_refusal_snapshot === true;
  const priority = sessionPriority(diagnostics.session_priority);
  if (detail.live_state === "running") return (
    <div className="console-usage-detail">
      <header className="console-usage-detail-head">
        <div>
          <Pill tone="info">处理中</Pill>
          <h2>{text(detail.key_name)} · {model.requested || "—"}</h2>
          <p>{formatTime(detail.created_at)} · {text(detail.endpoint)}</p>
        </div>
        <button type="button" className="icon-btn ghost" aria-label="关闭详情" onClick={props.onClose}><X size={16} /></button>
      </header>
      <div className="console-usage-detail-links"><span>Usage ID</span><CopyValue value={detail.id} label="Usage ID" /></div>
      <div className="usage-payload-status">
        <span role="status">等待请求结束<small>收到回执后显示实际路由、耗时和用量。</small></span>
        <button type="button" className="ghost" disabled={props.loading} onClick={() => props.onOpenEvent(text(detail.id))}>刷新详情</button>
      </div>
    </div>
  );
  return (
    <div className="console-usage-detail">
      <header className="console-usage-detail-head">
        <div>
          <span className="console-eyebrow">REQUEST INSPECTOR</span>
          <h2>{text(detail.key_name)} · {model.requested || "—"}</h2>
          <p className="mono">{text(detail.request_method)} {text(snapshotOnly ? detail.endpoint : detail.request_url)}</p>
        </div>
        <button type="button" className="icon-btn ghost" aria-label="关闭详情" title="关闭详情" onClick={props.onClose}><X size={16} /></button>
      </header>

      <div className="console-usage-badges">{badges.map((badge, index) => <Pill key={`${badge.label}-${index}`} tone={badge.tone}><span title={badge.title}>{badge.label}</span></Pill>)}</div>
      <div className="console-usage-detail-links">
        <span>Usage ID</span><CopyValue value={detail.id} label="Usage ID" />
        <span>定位链接</span><CopyValue value={usagePermalink(window.location.origin, text(detail.id, ""))} label="Usage 定位链接" />
        {originalId && originalId !== detail.id ? <><span>原始 Usage</span><CopyValue value={originalId} label="原始 Usage ID" /><button type="button" className="ghost" onClick={() => props.onOpenEvent(originalId)}>查看原始 Usage</button></> : null}
      </div>
      <ReviewRouteDetail event={detail} diagnostics={diagnostics} />
      {(!props.loading || diagnostics.harness != null) &&
        <UsageHarnessDetail diagnostics={diagnostics} detail={detail} onScope={props.onHarness} />}
      {snapshotOnly && (
        <div className="usage-payload-status">
          <span role="status">已完成 · 日志同步中<small>当前显示实时摘要。入库后可按权限读取完整详情。</small></span>
          <button type="button" className="ghost" disabled={props.loading} onClick={() => props.onOpenEvent(text(detail.id))}>刷新详情</button>
        </div>
      )}
      {priority && <DetailSection title="会话选路">
        <div className="usage-priority">
          <div><Pill tone={priority.resumed ? "warning" : "info"}>{priority.label}</Pill>
            {priority.status && <strong>HTTP {priority.status}</strong>}
            {priority.completed && <span>最终由 {priority.completed} 完成</span>}</div>
          <p>{priority.reason}{priority.age != null && ` · 距上轮 ${formatDuration(priority.age)}`}</p>
          {priority.resumed && <p>已回到主链{priority.excluded && `，本轮跳过已尝试的 ${priority.target}`}。</p>}
          {priority.degraded && <p>共享会话记录暂不可用</p>}
          {priority.source && priority.source !== detail.id &&
            <button type="button" className="ghost" onClick={() => props.onOpenEvent(priority.source)}>查看上轮 Usage</button>}
        </div>
      </DetailSection>}
      {!deniedHarness && !snapshotOnly && props.detail.payload_deferred === true && (
        <div className="usage-payload-status">
          <span role="status">
            {payload.failed ? "原文读取失败，仍可查看请求链" : payload.busy ? "正在读取原文…" :
              payload.loaded ? "已加载完整报文" : "原文按需读取"}
            {numberValue(detail.request_body_bytes) > 0 && <small>原请求 {formatBytes(detail.request_body_bytes)}</small>}
          </span>
          {payload.loaded && <button type="button" className="ghost"
            onClick={() => payloadSection.current?.scrollIntoView({ block: "start" })}>定位报文</button>}
          <button type="button" className="ghost" onClick={payload.busy || payload.loaded ? payload.release : payload.load}>
            {payload.busy ? "取消加载" : payload.loaded ? "释放原文" : payload.failed ? "重试加载" : "加载完整报文"}
          </button>
        </div>
      )}
      {localPing && <DetailSection title="本地探活">
        <KeyValueGrid items={[
          { label: "请求 → 响应", value: probe.kind === "exact_ok" ? "Reply with exactly: OK → OK" : "ping → pong" },
          { label: "交付方式", value: probe.stream === true ? "本地 SSE" : "本地 JSON" },
          { label: "上游请求", value: "0 次" },
          { label: "模型用量", value: "0 Token · 0 积分" },
        ]} />
        <p className="console-muted">网关直接应答，没有使用上游账号。模型权限和可用性需要单独核验。</p>
      </DetailSection>}
      <ScreeningDetail diagnostics={diagnostics} onOpen={props.onOpenEvent} />
      {!localPing && !diagnostics.request_chain && <UsageModelDecision diagnostics={diagnostics} row={detail} onOpenEvent={props.onOpenEvent} />}
      {diagnostics.request_chain ? <UsageRequestChainDetail chain={asObject(diagnostics.request_chain)} event={detail} onOpenEvent={props.onOpenEvent} /> : fallback ? <UsageFallbackDetail fallback={fallback} eventId={text(detail.id, "")} onOpenEvent={props.onOpenEvent} /> : null}
      {errorSummary ? <div className="console-usage-error"><strong>{diagnostics.request_chain ? asObject(diagnostics.request_chain).record_kind === "request" ? "最终结果 · " : "当前尝试 · " : ""}{status ? `HTTP ${status}` : "请求异常"}</strong><span>{errorSummary}</span></div> : null}

      {!localPing && !localSkip && !diagnostics.request_chain && (diagnostics.protocol_attempts || diagnostics.upstream_protocol || (diagnostics.client_protocol && detail.provider_type === "kiro" && !reviewAttempts.length && !safeguards.synthetic_response)) ?
        <DetailSection title="实际协议">
          {diagnostics.client_protocol ? <p className="console-muted">客户端入口 · {protocolName(diagnostics.client_protocol)}</p> : null}
          <UsageProtocolTimeline diagnostics={diagnostics} showMissing />
        </DetailSection> : null}
      {!localPing && <UsageAccountAttempts detail={detail} />}
      {!localPing && !diagnostics.request_chain && <AccountTimeline diagnostics={diagnostics} />}
      <KiroSessionUsage diagnostics={diagnostics} />
      <UsageContextCompaction value={asObject(diagnostics.kiro_context_compaction)} />
      <DetailSection title="请求概览">
        <KeyValueGrid items={[
          { label: "Event ID", value: text(detail.id) },
          { label: "时间", value: formatTime(detail.created_at) },
          { label: "Key", value: `${text(detail.key_name)} · ${text(detail.key_id)}` },
          { label: "账号", value: localPing ? "本地应答" : localSkip ? "跳过 Kiro 推理" : text(detail.account_name) },
          { label: "请求模型", value: model.requested || "—" },
          { label: "映射模型", value: localPing ? "未调用模型" : model.effective || model.requested || "—" },
          { label: "模型配置", value: model.profile || "—" },
          { label: "Endpoint", value: text(detail.endpoint) },
          { label: "客户端", value: `${text(detail.client_ip)} · ${text(detail.ip_region)}` },
          { label: "状态", value: status ? `HTTP ${status}${detail.stream_completed_cleanly === false ? " · 流未完成" : ""}` : "—", tone: detail.stream_completed_cleanly === false || detail.downstream_disconnect === true ? "warning" : status >= 200 && status < 300 ? "success" : "danger" },
          { label: "请求 Body", value: formatBytes(detail.request_body_bytes) },
          { label: "流式字节", value: formatBytes(detail.bytes_streamed) },
          { label: "Final event", value: text(detail.final_event_type) },
          { label: "请求形态", value: stream.shape, tone: stream.shapeTone },
          { label: "结束方式", value: stream.outcome, tone: stream.outcomeTone },
          { label: "Stream 证据", value: stream.evidence || "—" },
        ]} />
      </DetailSection>

      {reviews.map(review => <ReviewDetail key={review.record.kind + review.reviewId} review={review} onOpen={props.onOpenEvent} />)}

      {reviewLink ? <DetailSection title="关联审核">
        <KeyValueGrid items={[
          { label: "Review ID", value: text(reviewLink.review_id) },
          { label: "Review Key", value: text(reviewLink.review_key_id) },
        ]} />
      </DetailSection> : null}

      {detail.provider_type === "opencode" && accountAttempts.length ? <DetailSection title="账号尝试顺序">
        <ol className="console-fallback-route-list">{accountAttempts.map((attempt, index) => <li className="console-fallback-route-step" key={`${text(attempt.account_name)}-${index}`}>
          <div className="console-fallback-route-marker">{index + 1}</div>
          <div className="console-fallback-route-body"><strong>{text(attempt.account_name)} · HTTP {text(attempt.status_code)}</strong>
            <p>{text(attempt.kind, "账号选择")} · {text(attempt.reason, "完成")} · 耗时 {formatDuration(attempt.latency_ms)}</p>
          </div>
        </li>)}</ol>
      </DetailSection> : null}

      {reviewAttempts.length ? <DetailSection title="审核节点顺序">
        <ol className="console-fallback-route-list">{reviewAttempts.map((attempt, index) => {
          const usageId = text(attempt.usage_event_id, "");
          const plannedUsageId = text(attempt.planned_usage_event_id, "");
          return <li className="console-fallback-route-step" key={`${text(attempt.provider_type)}-${index}`}>
            <div className="console-fallback-route-marker">{index + 1}</div>
            <div className="console-fallback-route-body"><strong>{text(attempt.provider_type, "Kiro")} · {text(attempt.model)} · HTTP {text(attempt.status_code)}</strong>
              <UsageProtocolTimeline diagnostics={attempt} />
              <p>{attempt.account_name ? `账号 ${text(attempt.account_name)} · ` : ""}耗时 {formatDuration(attempt.latency_ms)} · {text(attempt.error_class, text(attempt.failure_kind, text(attempt.outcome, "未记录结果")))}{attempt.next_action ? ` · ${text(attempt.next_action)}` : ""}</p>
              {usageId ? <button type="button" className="ghost" onClick={() => props.onOpenEvent(usageId)}>查看节点 Usage</button> : plannedUsageId ? <button type="button" className="ghost" onClick={() => props.onOpenEvent(plannedUsageId)}>查看预留 Usage（可能尚未生成）</button> : <span className="console-muted">无独立 Usage</span>}
            </div>
          </li>;
        })}</ol>
      </DetailSection> : null}

      <UsageDecisions safeguards={safeguards} />

      {typeof originalBudget === "number" ? <DetailSection title="Grok 思考预算转换">
        <KeyValueGrid items={[
          { label: "原始 thinking.budget_tokens", value: String(originalBudget) },
          { label: "显式 effort", value: text(asObject(reasoningAdaptation.requested).effort, "未指定") },
          { label: "实际 reasoning.effort", value: text(reasoningAdaptation.effective) },
        ]} />
        <p>Grok 使用思考强度控制推理；固定预算已转换为 effort，显式 effort 优先。该转换不保证原始 token 上限。</p>
      </DetailSection> : null}

      {webSearch.requested === "cached" && webSearch.effective === "live" ? (
        <DetailSection title="Grok 搜索模式转换">
          <p>客户端请求缓存搜索；根据网关配置，已转换为 Grok 实时搜索。</p>
          <KeyValueGrid items={[
            { label: "请求模式", value: "缓存搜索（external_web_access=false）" },
            { label: "实际模式", value: "实时搜索", tone: "warning" },
            { label: "转换工具数", value: String(numberValue(webSearch.tool_count)) },
          ]} />
        </DetailSection>
      ) : null}

      {timeouts.length > 0 ? <KiroTimeoutDetail timeouts={timeouts} /> : null}

      {runtime ? <KiroRuntimeErrorDetail runtime={runtime} /> : null}

      <TimingBreakdown detail={detail} />
      <CursorRequestChainBreakdown detail={detail} diagnostics={diagnostics} />
      <RouteResolveBreakdown detail={detail} diagnostics={diagnostics} />

      {deniedHarness ? <DetailSection title="用量与原文">
        <span>请求在网关停止，没有模型调用或积分消耗。未保存请求正文。</span>
      </DetailSection> : <DetailSection title="Token、Credit 与特殊状态">
        <div className="console-token-grid">
          {localSkip ? <div><span>Kiro 推理</span><strong>未调用</strong></div> : continuation ? <>
            <div><span>计数来源</span><strong>{continuation.label}</strong></div>
            {continuation.kind !== "unknown" && <>
              <div><span>回复普通输入</span><strong>{compactNumber(continuation.input)}</strong></div>
              <div><span>回复缓存读 / 写</span><strong>{compactNumber(continuation.read)} / {compactNumber(continuation.write)}</strong></div>
              <div><span>回复输出</span><strong>{compactNumber(continuation.output)}</strong></div>
            </>}
          </> : <>
          <div><span>真实 Input</span><strong>{cursorTokens ? cursorTokens.input === null ? "未报告" : compactNumber(cursorTokens.input) : compactNumber(inputTokens)}</strong></div>
          <div><span>{cursorTokens ? "Cache read" : "Input cached"}</span><strong>{cursorTokens ? cursorTokens.read === null ? "未报告" : compactNumber(cursorTokens.read) : compactNumber(detail.input_cached_tokens)}</strong></div>
          {cursorTokens && <div><span>Cache write</span><strong>{cursorTokens.write === null ? "未报告" : compactNumber(cursorTokens.write)}</strong></div>}
          <div><span>Output</span><strong>{cursorTokens ? cursorTokens.output === null ? "未报告" : compactNumber(cursorTokens.output) : compactNumber(detail.output_tokens)}</strong></div>
          </>}
          <div><span>Billable</span><strong>{continuation ? continuation.kind === "shared" ? "已合并计量" : "—" : cursorTokens && !cursorTokens.complete ? "计数不完整" : compactNumber(detail.billable_tokens)}</strong></div>
          {cursorTokens ? <><div><span>计数来源</span><strong>{cursorTokens.source}</strong></div><div><span>估算 Input / Output（不计入真实用量）</span><strong>{cursorTokens.estimatedInput === null ? "—" : compactNumber(cursorTokens.estimatedInput)} / {cursorTokens.estimatedOutput === null ? "—" : compactNumber(cursorTokens.estimatedOutput)}</strong></div></> : null}
          <div><span>Credit</span><strong>{typeof detail.credit_usage === "number" ? detail.credit_usage.toFixed(4) : "—"}</strong></div>
          {detail.provider_type === "opencode" ? <div><span>上游费用（USD）</span><strong>{typeof asObject(diagnostics.provider_usage_body).cost === "number" ? `$${numberValue(asObject(diagnostics.provider_usage_body).cost).toFixed(6)}` : "未报告"}</strong></div> : null}
          <div><span>Output 速度</span><strong>{tps > 0 ? `${tps.toFixed(1)} t/s` : "—"}</strong></div>
        </div>
        <KeyValueGrid items={[
          continuation ? { label: "Token 回执", value: continuation.label, tone: continuation.kind === "unknown" ? "neutral" : "info" }
            : { label: "Token usage 缺失", value: boolValue(detail.usage_missing) ? "是" : "否", tone: boolValue(detail.usage_missing) ? "warning" : "success" },
          { label: "Credit 缺失", value: boolValue(detail.credit_usage_missing) ? "是" : "否", tone: boolValue(detail.credit_usage_missing) ? "warning" : "success" },
          { label: "同号重试", value: <>{compactNumber(detail.same_account_retry_count)} · <LatencyValue value={detail.same_account_retry_delay_ms} kind="phase" /></> },
          { label: "重试原因", value: Array.isArray(detail.same_account_retry_reasons) ? detail.same_account_retry_reasons.map((item) => text(item)).join("；") || "—" : "—" },
          { label: "上游 Header 超时", value: latestHeaderTimeout ? `${compactNumber(headerTimeouts.length)} 次 · deadline ${formatDuration(latestHeaderTimeout.timeoutMs)}` : "否", tone: latestHeaderTimeout ? "warning" : "success" },
          { label: "Quota failover", value: compactNumber(detail.quota_failover_count) },
          { label: "本次因会话封禁返回 403", value: boolValue(detail.session_blocked) ? "是" : "否", tone: boolValue(detail.session_blocked) ? "danger" : "neutral" },
          { label: "错误分类", value: text(detail.error_class) },
          { label: "图片数量", value: compactNumber(detail.response_image_count ?? detail.image_count) },
        ]} />
      </DetailSection>}

      <DetailSection title="路由诊断">
        <CopyBlock title="Routing diagnostics" value={detail.routing_diagnostics_json} />
      </DetailSection>

      <div ref={payloadSection} />
      {!snapshotOnly && <DetailSection title={detail.payload_deferred ? "请求头" : "消息与 Headers"}>
        <div className="console-payload-grid">
          {!detail.payload_deferred && <CopyBlock title="Last message" value={detail.last_message_content} />}
          <CopyBlock title="Request headers" value={detail.request_headers_json} />
          <CopyBlock title="Upstream headers / request metadata" value={detail.upstream_request} />
        </div>
      </DetailSection>}

      {!deniedHarness && !snapshotOnly && <DetailSection title="完整请求与响应">
        {detail.payload_deferred ? <div className="usage-payload-status">
          <span>{payload.busy ? "正在读取原文…" : payload.failed ? "读取失败" : "消息、请求体和响应体尚未加载"}</span>
          <button type="button" className="ghost" onClick={payload.busy ? payload.release : payload.load}>
            {payload.busy ? "取消读取" : "读取原文"}
          </button>
        </div> : <div className="console-payload-grid">
          <CopyBlock title="Client request body" value={detail.client_request_body_json} />
          <CopyBlock title="Full request" value={detail.full_request_json} />
          <CopyBlock title="Upstream request body" value={detail.upstream_request_body_json} />
          <CopyBlock title="Error body" value={bedrockErrorText(detail.error_body)} />
          <CopyBlock title="Response body" value={detail.response_body} />
        </div>}
      </DetailSection>}

      <RawEventInspector detail={detail} />
    </div>
  );
}

function optionValues(value: unknown): string[] {
  return asArray(value).map((entry) => isObject(entry) ? text(entry.name ?? entry.value ?? entry.id, "") : text(entry, "")).filter(Boolean);
}

// Lists, details and autocomplete share one server-side query permit. Never
// start an archive scan for an input the operator has not interacted with.
function useUsageSuggestions(draft: UsageFilters, busy: boolean) {
  const scope = useMemo(() => ({
    provider: draft.provider, source: draft.source,
    harness: draft.harness, harness_signature: draft.signature,
    start_ms: startTime(draft), end_ms: timestamp(draft.end),
  }), [draft.provider, draft.source, draft.harness, draft.signature, draft.start, draft.end, draft.reviewRoutes, draft.reviewHistory]);
  const [focused, setFocused] = useState(false);
  const [cache, setCache] = useState<{ scope: typeof scope; options: JsonObject }>();
  const options = cache?.scope === scope ? cache.options : undefined;
  useEffect(() => {
    if (!focused || busy || options) return;
    const controller = new AbortController();
    const timer = window.setTimeout(() => {
      void gatewayApi.usageFilters(scope, controller.signal).then((values) => {
        if (!controller.signal.aborted) setCache({ scope, options: values });
      }, () => { /* The current page remains usable if suggestions are unavailable. */ });
    }, 200);
    return () => {
      window.clearTimeout(timer);
      controller.abort();
    };
  }, [focused, busy, scope, options]);
  return {
    filterOptions: options,
    suggestionProps: { onFocus: () => setFocused(true), onBlur: () => setFocused(false) },
  };
}

function initialUsageFilters(): UsageFilters {
  const params = new URLSearchParams(window.location.search);
  const provider = params.get("provider") ?? window.location.pathname.split("/")[3];
  return {
    ...DEFAULT_FILTERS,
    ...harnessScope(params.get("harness"), params.get("harness_signature")),
    reviewRoutes: params.get("review_routes") === "true",
    reviewHistory: params.get("review_window") === "all",
    provider: isInventoryProvider(provider) ? provider : "",
    keyId: params.get("key") ?? "",
    model: params.get("model") ?? "",
    account: params.get("account") ?? "",
    endpoint: params.get("endpoint") ?? "",
    statusKind: params.get("status") ?? "",
    statusCode: params.get("code") ?? "",
    source: params.get("source") ?? DEFAULT_FILTERS.source,
    start: params.get("start") ?? "",
    end: params.get("end") ?? "",
  };
}

export function UsagePage() {
  const [snapshot, setSnapshot] = useState<JsonObject>({});
  const [keys, setKeys] = useState<JsonObject[]>([]);
  const [draft, setDraft] = useState<UsageFilters>(initialUsageFilters);
  const [applied, setApplied] = useState<UsageFilters>(initialUsageFilters);
  const [offset, setOffset] = useState(() => {
    const value = Number(new URLSearchParams(window.location.search).get("offset"));
    return Number.isFinite(value) && value >= 0 ? Math.floor(value) : 0;
  });
  const [selected, setSelected] = useState<JsonObject | null>(null);
  const [detail, setDetail] = useState<JsonObject | null>(null);
  const [detailLoading, setDetailLoading] = useState(false);
  const [advancedFiltersOpen, setAdvancedFiltersOpen] = useState(false);
  const initialUsageId = useRef(new URLSearchParams(window.location.search).get("usage_id")?.trim() ?? "");
  const [usageId, setUsageId] = useState(initialUsageId.current);
  const detailRequest = useRef<AbortController | null>(null);
  useEffect(() => () => detailRequest.current?.abort(), []);
  const detailPanel = useRef<HTMLElement>(null);
  const keyCache = useRef<Record<string, JsonObject[]>>({});

  const [scan, setScan] = useState<ArchiveScan | null>(null);
  const query = useMemo<UsageQuery>(() => ({
      provider: applied.provider,
      harness: applied.harness,
      harness_signature: applied.signature,
      review_routes: applied.reviewRoutes,
      limit: PAGE_SIZE,
      offset,
      key_id: applied.keyId,
      model: applied.model,
      account_name: applied.account,
      endpoint: applied.endpoint,
      status_code: applied.statusCode || undefined,
      status_kind: applied.statusKind,
      source: applied.source,
      start_ms: startTime(applied),
      end_ms: timestamp(applied.end),
    }), [applied, offset]);
  const fetchUsage = useCallback((signal: AbortSignal) => {
    setScan(null);
    return gatewayApi.usage(query, signal, setScan);
  }, [query]);
  const { load, loading, error, setError } = useConsoleLoad(fetchUsage, setSnapshot);
  const live = useLiveUsage(query, snapshot, load);
  const { filterOptions, suggestionProps } = useUsageSuggestions(draft, loading || detailLoading);

  useEffect(() => {
    const params = new URLSearchParams();
    if (applied.provider) params.set("provider", applied.provider);
    if (applied.harness) params.set("harness", applied.harness);
    if (applied.reviewRoutes) {
      params.set("review_routes", "true");
      if (applied.reviewHistory) params.set("review_window", "all");
    }
    if (applied.signature) params.set("harness_signature", applied.signature);
    if (applied.keyId) params.set("key", applied.keyId);
    if (applied.model) params.set("model", applied.model);
    if (applied.account) params.set("account", applied.account);
    if (applied.endpoint) params.set("endpoint", applied.endpoint);
    if (applied.statusKind) params.set("status", applied.statusKind);
    if (applied.statusCode) params.set("code", applied.statusCode);
    if (applied.source !== DEFAULT_FILTERS.source) params.set("source", applied.source);
    if (applied.start) params.set("start", applied.start);
    if (applied.end) params.set("end", applied.end);
    if (offset > 0) params.set("offset", String(offset));
    if (selected?.id) params.set("usage_id", text(selected.id));
    const next = params.toString();
    window.history.replaceState({}, "", `${window.location.pathname}${next ? `?${next}` : ""}`);
  }, [applied, offset, selected?.id]);

  const loadKeys = useCallback(async (providers: readonly InventoryProvider[]) => {
    const missing = providers.filter((provider) => provider === "kiro" && !keyCache.current[provider]);
    if (!missing.length) return;
    const snapshots = await Promise.all(missing.map(async (provider) => [provider, await gatewayApi.keys(provider, "?limit=200&offset=0").catch(() => ({}))] as const));
    for (const [provider, snapshot] of snapshots) keyCache.current[provider] = listAt(snapshot, "keys");
    const merged = Object.values(keyCache.current).flat();
    setKeys(merged.filter((key, index) => merged.findIndex((candidate) => text(candidate.id) === text(key.id)) === index));
  }, []);

  useEffect(() => {
    if (draft.provider) void loadKeys([draft.provider]);
  }, [draft.provider, loadKeys]);

  const openDetail = useCallback(async (row: JsonObject, related = false) => {
    setUsageId(text(row.id, ""));
    detailRequest.current?.abort();
    const controller = new AbortController();
    detailRequest.current = controller;
    const previousSelected = selected;
    const previousDetail = detail;
    setError(null);
    setSelected(row);
    setDetail(row);
    if (row.live_snapshot === true && !related) {
      detailRequest.current = null;
      setDetailLoading(false);
      return;
    }
    setDetailLoading(true);
    try {
      const next = await gatewayApi.usageDetail(text(row.id, ""), controller.signal);
      if (next.id !== row.id) throw new Error("Usage 记录不匹配");
      if (!controller.signal.aborted) setDetail(!next.liftgate_usage && row.liftgate_usage ? { ...next, liftgate_usage: row.liftgate_usage } : next);
    } catch (detailError) {
      if (!controller.signal.aborted) {
        const message = detailError instanceof Error ? detailError.message : String(detailError);
        setError(`无法加载 Usage ${text(row.id)}：${message}。请核对 ID；新日志可能尚未同步，历史日志可能已过保留期。`);
        if (related) {
          setSelected(previousSelected);
          setDetail(previousDetail);
        } else setDetail(row);
      }
    } finally {
      if (detailRequest.current === controller && !controller.signal.aborted) {
        detailRequest.current = null;
        setDetailLoading(false);
      }
    }
  }, [selected, detail, applied.provider]);

  useEffect(() => {
    const id = initialUsageId.current;
    if (!id || loading) return;
    // Only the mounted effect consumes the deep link, including StrictMode's
    // setup/cleanup check. An aborted first mount must not lose the lookup.
    let active = true;
    queueMicrotask(() => {
      if (!active) return;
      initialUsageId.current = "";
      void openDetail({ id }, true);
    });
    return () => { active = false; };
  }, [openDetail, loading]);

  useEffect(() => {
    if (detail?.id && !detailLoading) detailPanel.current?.scrollIntoView({ block: "start" });
  }, [detail?.id, detailLoading]);

  const lookupUsage = (event: FormEvent) => {
    event.preventDefault();
    const id = usageId.trim();
    if (id) void openDetail({ id }, true);
  };

  const events = live.events;
  const indexedDetail = useRef<JsonObject | null>(null);
  useEffect(() => {
    if (!detail?.live_snapshot || detailLoading) return;
    const current = events.find(row => row.id === detail.id);
    if (!current || current === detail) return;
    if (current.live_snapshot === true) {
      if (detail.live_state === "running" && current.live_state === "completed") setDetail(current);
    } else if (indexedDetail.current !== current) {
      indexedDetail.current = current;
      void openDetail(current, true);
    }
  }, [events, detail, detailLoading, openDetail]);
  const attribution = useMemo(() => events.map(row => {
    const diagnostics = parseJsonObject(row.routing_diagnostics_json);
    return { info: readHarness(diagnostics), diagnostics, eventId: text(row.id, "") };
  }), [events]);
  const cacheTraces = events.map(dispatchTrace).filter((trace): trace is DispatchTracePresentation => trace != null);
  const cacheLayerCounts = cacheTraces.reduce<Record<string, number>>((counts, trace) => {
    counts[trace.terminalLayer] = (counts[trace.terminalLayer] ?? 0) + 1;
    return counts;
  }, {});
  const cacheTraceTotalUs = cacheTraces.reduce((sum, trace) => sum + trace.totalUs, 0);
  const cacheTraceAvgUs = cacheTraceTotalUs / Math.max(1, cacheTraces.length);
  const cacheTraceMaxUs = Math.max(0, ...cacheTraces.map((trace) => trace.totalUs));
  const kiroRetries = kiroRetrySummary(events);
  const total = numberValue(snapshot.total);
  const pageOptions = (field: string) => !loading && draft.provider === applied.provider
    && draft.source === applied.source && draft.harness === applied.harness
    && draft.signature === applied.signature && draft.start === applied.start && draft.end === applied.end
    ? [...new Set(events.map(row => text(row[field], "")).filter(Boolean))] : [];
  const modelOptions = filterOptions ? optionValues(filterOptions.models) : pageOptions("model");
  const accountOptions = filterOptions ? optionValues(filterOptions.accounts) : pageOptions("account_name");
  const endpointOptions = filterOptions ? optionValues(filterOptions.endpoints) : pageOptions("endpoint");
  if (!draft.provider || draft.provider === "kiro") {
    for (const path of ["/v1/responses", "/v1/messages"]) {
      if (!endpointOptions.includes(path)) endpointOptions.push(path);
    }
  }
  const activeFilterCount = usageFilterCount(applied);
  const draftFilterCount = usageFilterCount(draft);
  const advancedDraftCount = [draft.endpoint, draft.statusKind, draft.statusCode, draft.source !== "hot" ? draft.source : ""].filter(Boolean).length;
  const filtersDirty = (Object.keys(DEFAULT_FILTERS) as Array<keyof UsageFilters>).some((key) => draft[key] !== applied[key]);
  const canResetFilters = draftFilterCount > 0 || activeFilterCount > 0 || filtersDirty;
  const sourceLabel = applied.source === "archive" ? "历史归档" : applied.source === "all" ? "在线 + 归档" : "在线数据";
  const statusLabel = applied.statusKind === "ok" ? "仅正常 2xx" : applied.statusKind === "non_ok" ? "仅异常请求" : applied.statusCode ? `HTTP ${applied.statusCode}` : "全部状态";

  const updateDraft = (patch: Partial<UsageFilters>) => setDraft((current) => ({ ...current, ...patch }));
  const applyFilters = (event: FormEvent) => {
    event.preventDefault();
    if (draft.start && draft.end && numberValue(timestamp(draft.start)) > numberValue(timestamp(draft.end))) {
      setError("开始时间不能晚于结束时间。");
      return;
    }
    setError(null);
    setOffset(0);
    setApplied({ ...draft });
  };
  const closeDetail = () => {
    detailRequest.current?.abort();
    detailRequest.current = null;
    setSelected(null);
    setDetail(null);
    setDetailLoading(false);
  };
  const selectScope = (scope: Partial<UsageFilters>) => {
    closeDetail();
    setError(null);
    setOffset(0);
    updateDraft(scope);
    setApplied(current => ({ ...current, ...scope }));
  };
  const resetFilters = () => {
    closeDetail();
    setError(null);
    const filters = { ...DEFAULT_FILTERS };
    setDraft(filters);
    setOffset(0);
    setApplied(filters);
  };

  const datalists = useMemo(() => ({
    models: modelOptions,
    accounts: accountOptions,
    endpoints: endpointOptions,
  }), [modelOptions.join("\0"), accountOptions.join("\0"), endpointOptions.join("\0")]);

  return (
    <div className="console-page console-usage-page">
      <PageHeader
        eyebrow="USAGE LOG EXPLORER"
        title="请求追踪"
        description="从原始请求查看审核判定、各次上游尝试、延迟和计费用量。"
        meta={
          <div className="console-usage-live-metrics">
            <span className="console-usage-live-metric rpm" aria-label={`当前 ${compactNumber(snapshot.current_rpm)} RPM`}>
              <i />
              <Activity size={16} />
              <strong>{compactNumber(snapshot.current_rpm)}</strong>
              <b>RPM</b>
            </span>
            <span className="console-usage-live-metric inflight" aria-label={`当前 ${compactNumber(snapshot.current_in_flight)} 个请求处理中`}>
              <strong>{compactNumber(snapshot.current_in_flight)}</strong>
              <b>处理中</b>
            </span>
            <Pill tone="info">保留 {compactNumber(snapshot.retention_days)} 天</Pill>
          </div>
        }
        actions={<>
          <button type="button" aria-pressed={applied.reviewRoutes} className={applied.reviewRoutes ? "primary" : "ghost"}
            title="仅看内容审核拒绝及其后续转发，保留其他已应用的筛选条件"
            disabled={loading} onClick={() => selectScope({ reviewRoutes: !applied.reviewRoutes, reviewHistory: false })}>
            <ShieldAlert size={15} aria-hidden />审核分流
          </button>
          <RefreshButton loading={loading} onClick={() => void load()} />
        </>}
      />

      <section className="console-usage-lookup" aria-label="按 Usage ID 定位">
        <form onSubmit={lookupUsage}>
          <label htmlFor="usage-id-lookup">Usage ID</label>
          <input id="usage-id-lookup" value={usageId} onChange={event => setUsageId(event.target.value)} placeholder="粘贴完整 Usage ID，如 llm-usage-…" autoComplete="off" spellCheck={false} />
          <button type="submit" className="primary" disabled={detailLoading || !usageId.trim()}>{detailLoading ? "定位中…" : "定位日志"}</button>
        </form>
        <p className="console-muted">直接定位对应详情，跨 Provider 和在线 / 归档记录，不受下方筛选条件限制。详情中的定位链接可复制分享。</p>
      </section>

      {applied.reviewRoutes && applied.source !== "hot" && <div className="usage-review-range" role="group" aria-label="审核分流时间范围">
        <span>{sourceLabel}{applied.start || applied.end ? " · 自定义时间" : ""}</span>
        <button type="button" aria-pressed={reviewDay(applied)} onClick={() => selectScope({ start: "", end: "", reviewHistory: false })}>近 24 小时</button>
        <button type="button" aria-pressed={!applied.start && !applied.end && applied.reviewHistory} onClick={() => selectScope({ start: "", end: "", reviewHistory: true })}>全部保留期</button>
      </div>}
      {!loading && !error && <ArchiveGapNotice gap={snapshot.archive_gap} />}
      {loading && scan ? <div className="usage-archive-scan" role="status">
        <span>正在汇总归档 · 已读取 {scan.completed} / {scan.segments} 个分片</span>
        <progress aria-label="归档读取进度" value={scan.completed} max={scan.segments} />
        <button type="button" className="ghost" onClick={() => selectScope({ source: "hot", reviewHistory: false })}>切换为在线数据</button>
      </div> : applied.reviewRoutes && !error && <ReviewRouteSummary snapshot={snapshot} loading={loading} />}
      <StatStrip loading={loading} items={[
        { label: "匹配请求", value: compactNumber(total), hint: `本页 ${events.length} 条`, tone: "info" },
        { label: "Input uncached", value: compactNumber(pathValue(snapshot, "totals.input_uncached_tokens")), hint: "未缓存输入" },
        { label: "Input cached", value: compactNumber(pathValue(snapshot, "totals.input_cached_tokens")), hint: "缓存输入", tone: "success" },
        { label: "Output", value: compactNumber(pathValue(snapshot, "totals.output_tokens")), hint: "输出 Token" },
        { label: "Billable", value: compactNumber(pathValue(snapshot, "totals.billable_tokens")), hint: "计费 Token" },
        { label: "Credits", value: numberValue(pathValue(snapshot, "totals.credit_total")).toFixed(4), hint: `${compactNumber(pathValue(snapshot, "totals.credit_missing_events"))} missing`, tone: numberValue(pathValue(snapshot, "totals.credit_missing_events")) > 0 ? "warning" : "neutral" },
      ]} />


      {kiroRetries.requests > 0 ? (
        <Panel title="本页 Kiro 重试与错误" meta={<span>只统计当前页 {events.length} 条 Usage 中可识别的 Kiro 请求</span>}>
          <StatStrip loading={loading} items={[
            { label: "重试请求", value: compactNumber(kiroRetries.retryRequests), hint: `共 ${compactNumber(kiroRetries.requests)} 个 Kiro 请求`, tone: kiroRetries.retryRequests > 0 ? "warning" : "success" },
            { label: "同账号重试", value: compactNumber(kiroRetries.sameAccountRetries), hint: `累计等待 ${formatDuration(kiroRetries.sameAccountDelayMs)}`, tone: kiroRetries.sameAccountRetries > 0 ? "warning" : "neutral" },
            { label: "上游错误", value: compactNumber(kiroRetries.upstreamErrors), hint: `${compactNumber(kiroRetries.retriedErrors)} 已重试 · ${compactNumber(kiroRetries.terminalErrors)} 终止 · ${compactNumber(kiroRetries.timeoutEvents)} 超时 · ${compactNumber(kiroRetries.stallWarnings)} 停顿告警`, tone: kiroRetries.terminalErrors > 0 ? "danger" : "info" },
            { label: "建议等待", value: kiroRetries.maxRetryAfterMs > 0 ? formatDuration(kiroRetries.maxRetryAfterMs) : "—", hint: "上游 Retry-After 最大值", tone: kiroRetries.maxRetryAfterMs > 0 ? "warning" : "neutral" },
            { label: "明确停用 403", value: compactNumber(kiroRetries.suspended403), hint: `${compactNumber(kiroRetries.suspendedAccounts)} 个账号 · 仅匹配 suspended 文本`, tone: kiroRetries.suspended403 > 0 ? "danger" : "success" },
          ]} />
        </Panel>
      ) : null}

      <Panel title="本页 Dispatch 缓存路径" meta={<span>逐请求读取 routing diagnostics；统计范围仅为当前页 {events.length} 条</span>}>
        <StatStrip loading={loading} items={[
          { label: "本地内存终止", value: compactNumber(cacheLayerCounts.local_memory), hint: `${cacheTraces.length > 0 ? ((numberValue(cacheLayerCounts.local_memory) / cacheTraces.length) * 100).toFixed(1) : "0.0"}%`, tone: "success" },
          { label: "Valkey 终止", value: compactNumber(cacheLayerCounts.valkey), hint: "内存 miss 后命中", tone: "info" },
          { label: "PostgreSQL 终止", value: compactNumber(cacheLayerCounts.postgres), hint: "穿透共享缓存", tone: numberValue(cacheLayerCounts.postgres) > 0 ? "warning" : "success" },
          { label: "有链路记录", value: compactNumber(cacheTraces.length), hint: `${events.length - cacheTraces.length} 条无记录` },
          { label: "平均穿透耗时", value: formatMicroseconds(cacheTraceAvgUs), hint: "各层耗时之和" },
          { label: "最大穿透耗时", value: formatMicroseconds(cacheTraceMaxUs), hint: "当前页", tone: cacheTraceMaxUs >= 100_000 ? "warning" : "neutral" },
        ]} />
      </Panel>

      <section className="console-usage-filter-shell" aria-label="筛选 Usage 日志">
        <form className="console-usage-filter" onSubmit={applyFilters}>
          <div className="console-usage-filter-primary">
            <DateTimeRangeFilter recent={reviewDay(draft)} start={draft.start} end={draft.end} onChange={(range) => updateDraft({ ...range, reviewHistory: !range.start && !range.end && draft.reviewRoutes })} />
            <div className="console-usage-compact-field"><select aria-label="Provider" value={draft.provider} onChange={(event) => updateDraft({ provider: event.target.value as UsageFilters["provider"], keyId: "", model: "", account: "", endpoint: "" })}><option value="">全部 Provider</option><option value="kiro">Kiro</option><option value="cursor">Cursor / Grok Build</option><option value="opencode">OpenCode</option></select></div>
            <div className="console-usage-compact-field"><select aria-label="Key" value={draft.keyId} onFocus={() => { if (!draft.provider) void loadKeys(inventoryProviders); }} onChange={(event) => updateDraft({ keyId: event.target.value })}><option value="">全部 Key</option>{keys.filter((key) => !draft.provider || key.provider_type === draft.provider).map((key) => <option key={text(key.id)} value={text(key.id)}>{text(key.name)} · {text(key.id)}</option>)}</select></div>
            <div className="console-usage-compact-field"><input aria-label="账号" list="usage-accounts" {...suggestionProps} value={draft.account} onChange={(event) => updateDraft({ account: event.target.value })} placeholder="全部账号" /></div>
            <div className="console-usage-compact-field"><input aria-label="模型" list="usage-models" {...suggestionProps} value={draft.model} onChange={(event) => updateDraft({ model: event.target.value })} placeholder="全部模型" /></div>
            <button type="button" className={`console-usage-filter-expand ${advancedFiltersOpen ? "open" : ""}`} aria-expanded={advancedFiltersOpen} onClick={() => setAdvancedFiltersOpen((current) => !current)}>
              更多筛选
              {advancedDraftCount > 0 ? <span>{advancedDraftCount}</span> : null}
              <ChevronDown size={14} />
            </button>
          </div>
          {advancedFiltersOpen ? (
            <div className="console-usage-filter-advanced">
              <div className="console-usage-compact-field"><input aria-label="Endpoint" list="usage-endpoints" {...suggestionProps} value={draft.endpoint} onChange={(event) => updateDraft({ endpoint: event.target.value })} placeholder="全部 Endpoint" /></div>
              <div className="console-usage-compact-field"><select aria-label="状态类型" value={draft.statusKind} onChange={(event) => updateDraft({ statusKind: event.target.value })}><option value="">全部状态</option><option value="ok">正常 2xx</option><option value="non_ok">异常 / 非 2xx</option></select></div>
              <div className="console-usage-compact-field"><input aria-label="HTTP 状态码" type="number" min="100" max="599" value={draft.statusCode} onChange={(event) => updateDraft({ statusCode: event.target.value })} placeholder="HTTP 状态码，如 429" /></div>
              <div className="console-usage-compact-field"><select aria-label="数据来源" value={draft.source} onChange={(event) => updateDraft({ source: event.target.value })}><option value="hot">在线数据</option><option value="archive">历史归档</option><option value="all">在线 + 归档</option></select></div>
            </div>
          ) : null}
          <div className="console-usage-filter-footer">
            <div className="console-usage-filter-state">
              <i className={loading ? "loading" : filtersDirty ? "dirty" : "ready"} />
              <strong>{loading ? "正在查询" : filtersDirty ? "条件已修改，等待查询" : `${compactNumber(total)} 条匹配`}</strong>
              <span>已应用 {activeFilterCount} 项</span>
              <span>{sourceLabel}</span>
              <span>{statusLabel}</span>
            </div>
            <div className="console-usage-filter-actions">
              <button type="button" className="ghost" disabled={!canResetFilters || loading} onClick={resetFilters}><RotateCcw size={14} />重置</button>
              <button type="submit" className="primary" disabled={loading}><Filter size={14} />{loading ? "查询中…" : "查询"}</button>
            </div>
          </div>
          <datalist id="usage-accounts">{datalists.accounts.map((value) => <option key={value} value={value} />)}</datalist>
          <datalist id="usage-models">{datalists.models.map((value) => <option key={value} value={value} />)}</datalist>
          <datalist id="usage-endpoints">{datalists.endpoints.map((value) => <option key={value} value={value} />)}</datalist>
        </form>
      </section>

      {error ? <ErrorNotice error={error} onRetry={() => void load()} /> : null}

      <div className={`console-usage-workspace ${selected ? "with-detail" : ""}`}>
        <Panel title="请求日志" flush className="console-usage-list-panel">
          {live.enabled && <div className="usage-live-bar" data-online={!live.offline && !live.paused}>
            <strong><Activity size={15} />{live.paused ? "已暂停" : live.offline ? "实时连接中断" : "实时更新"}</strong>
            <span>{live.running} 条处理中 · {live.pending} 条实时摘要</span>
            <small>首页按 ID 合并，统计与分页只计已入库请求</small>
            <div>
              {(live.more || live.expanded) && <button type="button" className="ghost" disabled={live.paused}
                onClick={() => live.setExpanded(!live.expanded)}>{live.expanded ? "收起实时记录" : "更多实时记录"}</button>}
              <button type="button" className="ghost" onClick={() => live.setPaused(!live.paused)}>
                {live.paused ? "继续实时" : "暂停实时"}</button>
            </div>
          </div>}
          <UsageHarnessBar snapshot={snapshot} applied={applied} loading={loading || !!error}
            rows={attribution}
            onScope={selectScope} onExample={id => void openDetail({ id }, true)} />
          <div className="console-usage-legend">
            <span>请求形态</span><Pill tone="info">流式请求</Pill><Pill tone="neutral">非流式请求</Pill>
            <span>结束方式</span><Pill tone="success">正常结束</Pill><Pill tone="danger">下游连接中断</Pill><Pill tone="danger">上游 / 传输中断</Pill><Pill tone="warning">结束未标记</Pill>
            <span>Token</span><Pill tone="info">Usage 预减只改下游报告，I/C/O 保留真实值</Pill>
          </div>
          <div className="console-table-wrap console-usage-table-wrap">
            <table className="console-table console-usage-table">
              <thead><tr><th>客户端 / 时间</th><th>Key / 账号</th><th>模型</th><th>状态与特殊标记</th><th>Dispatch 缓存</th><th>请求形态 / 结束</th><th className="num">延迟</th><th className="num" title="Input / Cache / Output">输入/缓存/输出</th><th className="num" title="Billable / Credits">计费 / 积分</th></tr></thead>
              <tbody>
                {events.map((row, index) => {
                  const running = row.live_state === "running";
                  const badges = rowBadges(row);
                  const fallback = moderationFallback(row);
                  const model = modelPresentation(row);
                  const originalId = originalUsageId(row);
                  const selectedRow = text(selected?.id, "") === text(row.id, "");
                  const deniedHarness = row.error_class === "unknown_harness_with_system";
                  const { info, diagnostics } = attribution[index];
                  const localSkip = kiroHistorySkip(diagnostics) || kiroToolPolicy(diagnostics)?.skipped;
                  const errorSummary = deniedHarness || localSkip ? "" : bedrockErrorText(row.error_message, text(row.error_class, ""));
                  const tps = numberValue(row.latency_ms) > 0 && numberValue(row.output_tokens) > 0 ? numberValue(row.output_tokens) / (numberValue(row.latency_ms) / 1_000) : 0;
                  const stream = streamPresentation(row);
                  const cacheTrace = dispatchTrace(row);
                  const cursorTokens = cursorUsageTokens(row);
                  const continuation = !cursorTokens && continuationUsage(row, diagnostics);
                  return (
                    <tr key={text(row.id, String(index))} data-harness={info.id} data-live={text(row.live_state, "")} className={`clickable ${selectedRow ? "selected" : ""}`} tabIndex={0} onClick={() => void openDetail(row)} onKeyDown={(event) => { if (event.key === "Enter" || event.key === " ") { event.preventDefault(); void openDetail(row); } }}>
                      <td data-label="客户端 / 时间">
                        <div className="harness-identity"><HarnessBadge info={info} />
                          <HarnessSummary info={info} />
                          <strong className="usage-time">{formatTime(row.created_at)}</strong>
                          <span className="mono usage-id" title={text(row.id)}>{text(row.id)}</span>
                        </div>
                      </td>
                      <td data-label="Key / 账号"><strong title={text(row.key_id)}>{text(row.key_name)}</strong><span title={text(row.account_name)}>{text(row.account_name)}</span></td>
                      <td data-label="模型"><strong className="mono" title={model.requested}>{model.requested || "—"}</strong><span title={model.mapped ? model.effective : undefined}>{model.mapped ? `→ ${fallback?.role === "source" && fallback.targetProvider ? `${fallback.targetProvider} · ` : ""}${model.effective} · ` : ""}{text(row.endpoint)}</span>{originalId && originalId !== row.id ? <button type="button" className="ghost" onKeyDown={event => event.stopPropagation()} onClick={event => { event.stopPropagation(); void openDetail({ id: originalId }, true); }}>查看原始 Usage</button> : originalId ? <span>原始请求</span> : null}</td>
                      <td data-label="状态与特殊标记"><div className="console-usage-badges">{badges.map((badge, badgeIndex) => <Pill key={`${badge.label}-${badgeIndex}`} tone={badge.tone}><span title={badge.title}>{badge.label}</span></Pill>)}</div>{fallback?.reviewId ? <span className="mono usage-fallback-review" title={fallback.reviewId || "未记录 Review ID"}>Review · {fallback.reviewId ? `${fallback.reviewId.slice(0, 12)}${fallback.reviewId.length > 12 ? "…" : ""}` : "未记录"}</span> : null}{errorSummary ? <span className="usage-error-summary" title={errorSummary}>{errorSummary}</span> : null}</td>
                      <td data-label="Dispatch 缓存">{running ? <span>—</span> : cacheTrace ? <div className="usage-cache-path"><Pill tone={cacheTrace.tone}>{cacheTrace.terminalLabel}</Pill><strong title={cacheTrace.path}>{cacheTrace.path}</strong><span>{formatMicroseconds(cacheTrace.totalUs)}</span></div> : <span>无链路记录</span>}</td>
                      <td data-label="请求形态 / 结束"><div className="usage-stream-state"><Pill tone={stream.shapeTone}>{stream.shape}</Pill><Pill tone={stream.outcomeTone}>{stream.outcome}</Pill></div><span title={stream.evidence}>{stream.evidence}</span></td>
                      <td data-label="延迟" className="num">{running ? <span>等待结束</span> : <><div className="usage-latencies"><LatencyValue value={row.latency_ms} kind="total" label="整体" /><LatencyValue value={row.first_sse_write_ms} kind="first" label="出站首段 SSE" /><LatencyValue value={row.stream_finish_ms} kind="total" label="完成" /></div>{tps > 0 ? <span>{tps.toFixed(1)} t/s</span> : null}</>}</td>
                      <td data-label="输入/缓存/输出" className="num">{running ? <span>等待回执</span> : deniedHarness ? <span>未调用模型</span> : localSkip ? <span>未调用 Kiro</span> : continuation ? <>
                        {continuation.kind !== "unknown" && <div className="usage-token-triplet">
                          <span title="回复普通输入"><i>I</i>{compactNumber(continuation.input)}</span>
                          <span title="回复缓存读取"><i>R</i>{compactNumber(continuation.read)}</span>
                          <span title="回复缓存写入"><i>W</i>{compactNumber(continuation.write)}</span>
                          <span title="回复输出"><i>O</i>{compactNumber(continuation.output)}</span>
                        </div>}
                        <span>{continuation.label}</span>
                      </> : cursorTokens ? <><div className="usage-token-triplet"><span title="未缓存输入"><i>I</i>{cursorTokens.uncached === null ? "—" : compactNumber(cursorTokens.uncached)}</span><span title="缓存读取；— 表示未报告"><i>R</i>{cursorTokens.read === null ? "—" : compactNumber(cursorTokens.read)}</span><span title="缓存写入；— 表示未报告"><i>W</i>{cursorTokens.write === null ? "—" : compactNumber(cursorTokens.write)}</span><span title="输出"><i>O</i>{cursorTokens.output === null ? "—" : compactNumber(cursorTokens.output)}</span></div><span>{cursorTokens.source}</span></> : <div className="usage-token-triplet"><span><i>I</i>{compactNumber(row.input_uncached_tokens)}</span><span><i>C</i>{compactNumber(row.input_cached_tokens)}</span><span><i>O</i>{compactNumber(row.output_tokens)}</span></div>}</td>
                      <td data-label="计费 / 积分" className="num">{running ? <span>—</span> : deniedHarness ? <span>未计费</span> : localSkip ? <span>无推理用量</span> : <>
                        <strong className="tabular">{continuation ? continuation.kind === "shared" ? "已合并计量" : "—" : cursorTokens && !cursorTokens.complete ? "计数不完整" : `${compactNumber(row.billable_tokens)} billable`}</strong>
                        <span className={boolValue(row.credit_usage_missing) ? "usage-missing" : undefined}>{typeof row.credit_usage === "number" ? `${row.credit_usage.toFixed(4)} credits` : "credit —"}{boolValue(row.credit_usage_missing) ? " · missing" : ""}</span>
                      </>}</td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
            {!loading && events.length === 0 ? <div className="console-empty"><strong>当前筛选下没有 Usage 日志</strong><span>调整时间、数据来源或状态条件后重新查询。</span></div> : null}
          </div>
          <Pager offset={offset} limit={PAGE_SIZE} total={total} onChange={setOffset} />
        </Panel>

        {selected && detail ? (
          <aside ref={detailPanel} className="console-usage-inspector" aria-label="Usage 请求详情">
            <UsageDetail key={text(detail.id)} detail={detail} loading={detailLoading}
              onOpenEvent={(id) => void openDetail({ id }, true)} onClose={closeDetail} onHarness={selectScope} />
          </aside>
        ) : null}
      </div>
    </div>
  );
}
