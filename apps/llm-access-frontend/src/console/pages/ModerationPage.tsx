import { useConsoleLoad } from "../use-console-load";
import "./editorial-pages.css";
import { CheckCircle2, Plus, ShieldX, Trash2 } from "lucide-react";
import { type FormEvent, useCallback, useEffect, useMemo, useRef, useState } from "react";
import { api } from "../../api";
import type {
  ModerationAllowlistKeywordsPage,
  ModerationCategoriesResponse,
  ModerationKeywordsPage,
  ReviewedSession,
  ReviewedSessionsPage,
} from "../../types";
import {
  type Column,
  ConfirmDialog,
  DataTable,
  Drawer,
  ErrorNotice,
  JsonInspector,
  PageHeader,
  Pager,
  Panel,
  Pill,
  RefreshButton,
  StatStrip,
  StatusCell,
  Toolbar,
} from "../components";
import type { JsonObject, JsonValue } from "../model";
import { compactNumber, formatTime, text } from "../model";

type Tab = "sessions" | "keywords" | "allowlist" | "categories";

function asJson(value: unknown): JsonValue {
  return JSON.parse(JSON.stringify(value)) as JsonValue;
}

const EMPTY_SESSIONS: ReviewedSessionsPage = { sessions: [], total: 0, limit: 50, offset: 0, has_more: false };
const EMPTY_KEYWORDS: ModerationKeywordsPage = { keywords: [], total: 0, limit: 50, offset: 0, has_more: false, stats: { loaded: false, keyword_count: 0, allowlist_keyword_count: 0, banned_session_count: 0, suppressed_hit_count: 0, blocked_requests_total: 0 } };
const EMPTY_ALLOWLIST: ModerationAllowlistKeywordsPage = { allowlist_keywords: [], total: 0, limit: 50, offset: 0, has_more: false, stats: EMPTY_KEYWORDS.stats };
const EMPTY_CATEGORIES: ModerationCategoriesResponse = { categories: [] };

interface ImportState {
  kind: "keywords" | "allowlist" | "categories";
}

export function ModerationPage() {
  const [tab, setTab] = useState<Tab>("sessions");
  const [filter, setFilter] = useState<"all" | "none" | "ai" | "human">("all");
  const [note, setNote] = useState("");
  const [decisionError, setDecisionError] = useState("");
  const [sessions, setSessions] = useState(EMPTY_SESSIONS);
  const [keywords, setKeywords] = useState(EMPTY_KEYWORDS);
  const [allowlist, setAllowlist] = useState(EMPTY_ALLOWLIST);
  const [categories, setCategories] = useState(EMPTY_CATEGORIES);
  const [stats, setStats] = useState(EMPTY_KEYWORDS.stats);
  const [offset, setOffset] = useState(0);
  const [search, setSearch] = useState("");
  const [selected, setSelected] = useState<ReviewedSession | null>(null);
  const [packet, setPacket] = useState<JsonValue | null>(null);
  const [packetLoading, setPacketLoading] = useState(false);
  const [packetError, setPacketError] = useState<string | null>(null);
  const packetRequestSeq = useRef(0);
  const [reviewPending, setReviewPending] = useState(false);
  const [importState, setImportState] = useState<ImportState | null>(null);
  const [deleteTarget, setDeleteTarget] = useState<{ id: number | string; label: string } | null>(null);

  const fetchTab = useCallback(async (signal: AbortSignal) => {
    if (tab === "sessions") {
      const [data, summary] = await Promise.all([
        api.bannedSessions({ status: "banned", search, reviewed: filter, order: "desc", limit: 50, offset }, signal),
        api.moderationKeywords(1, 0, "", signal),
      ]);
      return { tab, data, stats: summary.stats } as const;
    }
    if (tab === "keywords") {
      const [data, catalog] = await Promise.all([
        api.moderationKeywords(50, offset, search, signal),
        api.moderationCategories(signal),
      ]);
      return { tab, data, catalog } as const;
    }
    if (tab === "allowlist") return { tab, data: await api.moderationAllowlist(50, offset, search, signal) } as const;
    return { tab, data: await api.moderationCategories(signal) } as const;
  }, [tab, offset, search, filter]);

  const applyTab = useCallback((result: Awaited<ReturnType<typeof fetchTab>>) => {
    switch (result.tab) {
      case "sessions": setSessions(result.data); setStats(result.stats); break;
      case "keywords": setCategories(result.catalog); setKeywords(result.data); setStats(result.data.stats); break;
      case "allowlist": setAllowlist(result.data); setStats(result.data.stats); break;
      case "categories": setCategories(result.data); break;
    }
  }, []);
  const { load, loading, error, setError } = useConsoleLoad(fetchTab, applyTab);

  const sessionRows = useMemo<JsonObject[]>(() => sessions.sessions.map((session) => asJson(session) as JsonObject), [sessions.sessions]);
  const keywordRows = useMemo<JsonObject[]>(() => keywords.keywords.map((keyword) => asJson(keyword) as JsonObject), [keywords.keywords]);
  const allowRows = useMemo<JsonObject[]>(() => allowlist.allowlist_keywords.map((keyword) => asJson(keyword) as JsonObject), [allowlist.allowlist_keywords]);
  const categoryRows = useMemo<JsonObject[]>(() => categories.categories.map((category) => asJson(category) as JsonObject), [categories.categories]);

  const sessionColumns: Column[] = [
    { key: "banned_at_ms", label: "封禁时间", render: (row) => <span className="mono small">{formatTime(row.banned_at_ms)}</span> },
    { key: "provider", label: "Provider", render: (row) => <Pill tone="info">{text(row.provider)}</Pill> },
    { key: "key_name", label: "Key", className: "strong" },
    { key: "matched_keyword", label: "命中词", render: (row) => <Pill tone="danger">{text(row.matched_keyword)}</Pill> },
    { key: "matched_categories", label: "分类", render: (row) => Array.isArray(row.matched_categories) ? row.matched_categories.join(", ") : "—" },
    { key: "review_status", label: "AI Review", render: (row) => <StatusCell value={row.review_status ?? "not reviewed"} /> },
    { key: "human_reviewed", label: "人工", render: (row) => <Pill tone={row.human_reviewed ? "success" : "neutral"}>{row.human_reviewed ? "已处理" : "待处理"}</Pill> },
  ];
  const keywordColumns: Column[] = [
    { key: "keyword", label: "关键词", className: "strong" },
    { key: "categories", label: "分类", render: (row) => Array.isArray(row.categories) ? row.categories.join(", ") : "—" },
    { key: "source", label: "来源", render: (row) => <Pill tone="info">{text(row.source)}</Pill> },
    { key: "note", label: "备注" },
    { key: "created_at_ms", label: "创建时间", render: (row) => <span className="mono small">{formatTime(row.created_at_ms)}</span> },
  ];
  const allowColumns: Column[] = [
    { key: "keyword", label: "白名单词", className: "strong" },
    { key: "source", label: "来源", render: (row) => <Pill tone="info">{text(row.source)}</Pill> },
    { key: "note", label: "备注" },
    { key: "created_at_ms", label: "创建时间", render: (row) => <span className="mono small">{formatTime(row.created_at_ms)}</span> },
  ];
  const categoryColumns: Column[] = [
    { key: "code", label: "Code", className: "strong", render: (row) => <span className="mono">{text(row.code)}</span> },
    { key: "label", label: "名称" },
    { key: "severity", label: "严重度", render: (row) => <Pill tone={row.severity === "high" ? "danger" : row.severity === "medium" ? "warning" : "neutral"}>{text(row.severity)}</Pill> },
    { key: "description", label: "说明" },
  ];

  const loadPacket = async (session: ReviewedSession) => {
    const requestSeq = ++packetRequestSeq.current;
    setPacket(null);
    setPacketError(null);
    setPacketLoading(true);
    try {
      const nextPacket = asJson(await api.packet(session.id));
      if (requestSeq === packetRequestSeq.current) setPacket(nextPacket);
    } catch (packetError) {
      if (requestSeq === packetRequestSeq.current) {
        setPacketError(packetError instanceof Error ? packetError.message : String(packetError));
      }
    } finally {
      if (requestSeq === packetRequestSeq.current) setPacketLoading(false);
    }
  };

  const openSession = (row: JsonObject) => {
    const session = sessions.sessions.find((item) => item.id === Number(row.id));
    if (!session) return;
    setNote("");
    setDecisionError("");
    setSelected(session);
    void loadPacket(session);
  };

  const closeSession = () => {
    if (reviewPending) return;
    packetRequestSeq.current += 1;
    setSelected(null);
    setPacket(null);
    setPacketError(null);
    setPacketLoading(false);
  };

  const review = async (banned: boolean) => {
    if (!selected) return;
    setReviewPending(true);
    setDecisionError("");
    try {
      const result = await api.reviewSession(selected.id, banned, note.trim() || (banned ? "人工维持封禁" : "人工解除封禁"));
      if (!result.reviewed || result.banned !== banned) throw Error("服务端未确认该判定，请刷新会话。");
      setSelected(null);
      await load();
    } catch (reviewError) {
      setDecisionError(reviewError instanceof Error ? reviewError.message : String(reviewError));
    } finally {
      setReviewPending(false);
    }
  };

  const remove = async () => {
    if (!deleteTarget) return;
    setReviewPending(true);
    try {
      if (tab === "keywords") await api.deleteKeyword(Number(deleteTarget.id));
      else if (tab === "allowlist") await api.deleteAllowlistKeyword(Number(deleteTarget.id));
      else if (tab === "categories") await api.deleteCategory(String(deleteTarget.id));
      setDeleteTarget(null);
      await load();
    } catch (deleteError) {
      setError(deleteError instanceof Error ? deleteError.message : String(deleteError));
    } finally {
      setReviewPending(false);
    }
  };

  const total = tab === "sessions" ? sessions.total : tab === "keywords" ? keywords.total : tab === "allowlist" ? allowlist.total : categories.categories.length;
  const rows = tab === "sessions" ? sessionRows : tab === "keywords" ? keywordRows : tab === "allowlist" ? allowRows : categoryRows;
  const columns = tab === "sessions" ? sessionColumns : tab === "keywords" ? keywordColumns : tab === "allowlist" ? allowColumns : categoryColumns;

  return (
    <div className="console-page">
      <PageHeader
        eyebrow="POLICY & MODERATION"
        title="同步审核"
        description="管理入口拦截规则和封禁会话。人工判定只更新会话状态，AI 复核独立运行。"
        meta={<Pill tone={stats.loaded ? "success" : "warning"}>{stats.loaded ? "门禁已加载" : "门禁状态未确认"}</Pill>}
        actions={<><a href="/console/system/runtime">审核配置</a><a href="/console/policy/ai-review">AI 复核</a><RefreshButton loading={loading} onClick={() => void load()} />{tab !== "sessions" ? <button type="button" className="primary" onClick={() => setImportState({ kind: tab as ImportState["kind"] })}><Plus size={15} />添加</button> : null}</>}
      />

      <StatStrip loading={loading} items={[
        { label: "关键词", value: compactNumber(stats.keyword_count), hint: "入口匹配", tone: "danger" },
        { label: "白名单", value: compactNumber(stats.allowlist_keyword_count), hint: "例外规则", tone: "success" },
        { label: "封禁会话", value: compactNumber(stats.banned_session_count), hint: `筛选结果 ${sessions.total}`, tone: "warning" },
        { label: "已拦截请求", value: compactNumber(stats.blocked_requests_total), hint: `已抑制 ${compactNumber(stats.suppressed_hit_count)} 次命中`, tone: "info" },
      ]} />

      <Panel flush>
        <Toolbar search={search} searchPlaceholder="搜索关键词、Key 或会话" onSearch={(value) => { setSearch(value); setOffset(0); }}>
          {tab === "sessions" && <select aria-label="复核进度" value={filter} onChange={event => {
            setFilter(event.target.value as typeof filter);
            setOffset(0);
          }}>
            <option value="all">全部会话</option><option value="none">待复核</option>
            <option value="ai">AI 已复核</option><option value="human">人工已处理</option>
          </select>}
          <div className="console-segments" role="tablist">
            {(["sessions", "keywords", "allowlist", "categories"] as Tab[]).map((key) => (
              <button key={key} type="button" role="tab" aria-selected={tab === key} className={tab === key ? "active" : ""} onClick={() => { setTab(key); setSearch(""); setOffset(0); }}>
                {{ sessions: "封禁会话", keywords: "关键词", allowlist: "白名单", categories: "分类" }[key]}
              </button>
            ))}
          </div>
        </Toolbar>
        {error ? <ErrorNotice error={error} onRetry={() => void load()} /> : null}
        <DataTable
          rows={rows}
          columns={columns}
          onSelect={tab === "sessions" ? openSession : undefined}
          rowActions={tab === "sessions" ? undefined : (row) => <button type="button" className="icon-btn ghost row-danger" aria-label="删除" title="删除" onClick={() => setDeleteTarget({ id: tab === "categories" ? text(row.code) : Number(row.id), label: text(row.keyword, text(row.code)) })}><Trash2 size={15} /></button>}
        />
        {tab !== "categories" ? <Pager offset={offset} limit={50} total={total} onChange={setOffset} /> : null}
      </Panel>

      <Drawer
        open={selected !== null}
        title={selected ? `Session #${selected.id}` : "封禁会话"}
        description={selected ? `${selected.provider} · ${selected.key_name} · ${selected.matched_keyword}` : undefined}
        onClose={closeSession}
        wide
        footer={selected ? <><button type="button" className="danger" disabled={reviewPending} onClick={() => void review(true)}><ShieldX size={15} />维持封禁</button><button type="button" className="primary" disabled={reviewPending} onClick={() => void review(false)}><CheckCircle2 size={15} />解除封禁</button></> : undefined}
      >
        {selected ? (
          <div className="console-detail-stack">
            <section className="ops-card">
              <h2>判定依据</h2>
              <ol className="policy-steps">
                <li><b>规则命中 · {selected.matched_keyword}</b><span>{selected.matched_categories.join(" / ")} · {formatTime(selected.banned_at_ms)}</span></li>
                <li><b>AI 复核 · {selected.review_decision ?? "暂无判定"}</b><span>{selected.review_rolled_back ? "已回滚" : selected.review_status}</span></li>
                <li><b>人工复核 · {selected.human_reviewed ? "已处理" : "待处理"}</b><span>{selected.review_note}</span></li>
              </ol>
              <label className="console-form-field">本次判定备注
                <textarea maxLength={500} value={note} onChange={event => setNote(event.target.value)} disabled={reviewPending} />
              </label>
              {decisionError && <ErrorNotice error={decisionError} />}
            </section>
            <details><summary>会话元数据</summary><JsonInspector value={asJson(selected)} /></details>
            {packetLoading ? <span>正在加载 Review packet…</span> : null}
            {packetError ? <ErrorNotice error={packetError} onRetry={() => void loadPacket(selected)} /> : null}
            {packet ? <JsonInspector value={packet} title="审核报文" /> : null}
          </div>
        ) : null}
      </Drawer>

      <ImportPolicyDialog state={importState} categories={categories.categories.map((category) => category.code)} onClose={() => setImportState(null)} onDone={() => { setImportState(null); void load(); }} />

      <ConfirmDialog open={deleteTarget !== null} title={`删除 ${deleteTarget?.label}？`} description="删除后门禁会热加载新的策略快照。" pending={reviewPending} onClose={() => setDeleteTarget(null)} onConfirm={() => void remove()} />
    </div>
  );
}

function ImportPolicyDialog(props: {
  state: ImportState | null;
  categories: string[];
  onClose: () => void;
  onDone: () => void;
}) {
  const [content, setContent] = useState("");
  const [note, setNote] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [selectedCategories, setSelectedCategories] = useState<string[]>([]);
  const [severity, setSeverity] = useState("high");
  const [label, setLabel] = useState("");
  const [pending, setPending] = useState(false);

  useEffect(() => {
    if (!props.state) return;
    setContent("");
    setNote("");
    setLabel("");
    setSelectedCategories([]);
    setError(null);
  }, [props.state]);

  const submit = async (event: FormEvent) => {
    event.preventDefault();
    if (!props.state) return;
    setPending(true);
    setError(null);
    try {
      if (props.state.kind === "keywords") {
        await api.importKeywords2({ content, format: "lines", note, categories: selectedCategories });
      } else if (props.state.kind === "allowlist") {
        await api.importAllowlist({ content, format: "lines", note });
      } else {
        await api.addCategories([{ code: content.trim(), label: label.trim(), description: note, severity }]);
      }
      props.onDone();
    } catch (submitError) {
      setError(submitError instanceof Error ? submitError.message : String(submitError));
    } finally {
      setPending(false);
    }
  };

  const title = props.state?.kind === "keywords" ? "添加关键词" : props.state?.kind === "allowlist" ? "添加白名单" : "添加分类";
  return (
    <Drawer open={props.state !== null} title={title} description="内容由服务端验证、去重并热加载。" onClose={props.onClose} footer={<><button type="button" className="ghost" onClick={props.onClose}>取消</button><button type="submit" form="policy-import" className="primary" disabled={pending}>{pending ? "提交中…" : "提交"}</button></>}>
      <form id="policy-import" className="console-form-stack" onSubmit={(event) => void submit(event)}>
        <label className="console-field"><span>{props.state?.kind === "categories" ? "分类 code" : "内容（每行一条）"}</span><textarea value={content} onChange={(event) => setContent(event.target.value)} /></label>
        {props.state?.kind === "categories" ? <><label className="console-field"><span>显示名称</span><input value={label} onChange={(event) => setLabel(event.target.value)} /></label><label className="console-field"><span>严重度</span><select value={severity} onChange={(event) => setSeverity(event.target.value)}><option value="low">low</option><option value="medium">medium</option><option value="high">high</option></select></label></> : null}
        {props.state?.kind === "keywords" ? <div className="console-check-grid">{props.categories.map((category) => <label key={category}><input type="checkbox" checked={selectedCategories.includes(category)} onChange={(event) => setSelectedCategories((current) => event.target.checked ? [...current, category] : current.filter((item) => item !== category))} />{category}</label>)}</div> : null}
        <label className="console-field"><span>{props.state?.kind === "categories" ? "说明" : "备注"}</span><input value={note} onChange={(event) => setNote(event.target.value)} /></label>
        {error ? <ErrorNotice error={error} /> : null}
      </form>
    </Drawer>
  );
}
