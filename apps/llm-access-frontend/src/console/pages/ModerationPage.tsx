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
  const [sessions, setSessions] = useState(EMPTY_SESSIONS);
  const [keywords, setKeywords] = useState(EMPTY_KEYWORDS);
  const [allowlist, setAllowlist] = useState(EMPTY_ALLOWLIST);
  const [categories, setCategories] = useState(EMPTY_CATEGORIES);
  const [stats, setStats] = useState(EMPTY_KEYWORDS.stats);
  const [offset, setOffset] = useState(0);
  const [search, setSearch] = useState("");
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [selected, setSelected] = useState<ReviewedSession | null>(null);
  const [packet, setPacket] = useState<JsonValue | null>(null);
  const [packetLoading, setPacketLoading] = useState(false);
  const [packetError, setPacketError] = useState<string | null>(null);
  const packetRequestSeq = useRef(0);
  const [reviewPending, setReviewPending] = useState(false);
  const [importState, setImportState] = useState<ImportState | null>(null);
  const [deleteTarget, setDeleteTarget] = useState<{ id: number | string; label: string } | null>(null);

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      if (tab === "sessions") {
        const [sessionPage, statsPage] = await Promise.all([
          api.bannedSessions({ status: "banned", search, reviewed: "all", order: "desc", limit: 50, offset }),
          api.moderationKeywords(1, 0, ""),
        ]);
        setSessions(sessionPage);
        setStats(statsPage.stats);
      } else if (tab === "keywords") {
        const page = await api.moderationKeywords(50, offset, search);
        setKeywords(page);
        setStats(page.stats);
      } else if (tab === "allowlist") {
        const page = await api.moderationAllowlist(50, offset, search);
        setAllowlist(page);
        setStats(page.stats);
      } else {
        setCategories(await api.moderationCategories());
      }
    } catch (loadError) {
      const detail = loadError instanceof Error ? loadError.message : String(loadError);
      const label = { sessions: "封禁会话", keywords: "关键词", allowlist: "白名单", categories: "分类" }[tab];
      setError(`${label}加载失败：${detail}`);
    } finally {
      setLoading(false);
    }
  }, [offset, search, tab]);

  useEffect(() => void load(), [load]);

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
    { key: "human_reviewed", label: "人工", render: (row) => <Pill tone={row.human_reviewed ? "success" : "neutral"}>{row.human_reviewed ? "reviewed" : "pending"}</Pill> },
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
    setSelected(session);
    void loadPacket(session);
  };

  const closeSession = () => {
    packetRequestSeq.current += 1;
    setSelected(null);
    setPacket(null);
    setPacketError(null);
    setPacketLoading(false);
  };

  const review = async (banned: boolean) => {
    if (!selected) return;
    setReviewPending(true);
    try {
      await api.reviewSession(selected.id, banned, banned ? "Kept banned in llm-access-frontend" : "Unbanned in llm-access-frontend");
      setSelected(null);
      await load();
    } catch (reviewError) {
      setError(reviewError instanceof Error ? reviewError.message : String(reviewError));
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
        title="审核策略"
        description="同步关键词门禁、白名单、分类和封禁会话共用同一管理面；AI Review 仍作为独立异步复核能力。"
        meta={<Pill tone={stats.loaded ? "success" : "warning"}>{stats.loaded ? "gate loaded" : "gate unavailable"}</Pill>}
        actions={<><RefreshButton loading={loading} onClick={() => void load()} />{tab !== "sessions" ? <button type="button" className="primary" onClick={() => setImportState({ kind: tab as ImportState["kind"] })}><Plus size={15} />添加</button> : null}</>}
      />

      <StatStrip loading={loading} items={[
        { label: "关键词", value: compactNumber(stats.keyword_count), hint: `${keywords.total} listed`, tone: "danger" },
        { label: "白名单", value: compactNumber(stats.allowlist_keyword_count), hint: `${allowlist.total} listed`, tone: "success" },
        { label: "封禁会话", value: compactNumber(stats.banned_session_count), hint: `${sessions.total} matched`, tone: "warning" },
        { label: "已拦截请求", value: compactNumber(stats.blocked_requests_total), hint: `${compactNumber(stats.suppressed_hit_count)} suppressed`, tone: "info" },
      ]} />

      <Panel flush>
        <Toolbar search={search} searchPlaceholder="搜索关键词、Key 或会话" onSearch={(value) => { setSearch(value); setOffset(0); }}>
          <div className="console-segments" role="tablist">
            {(["sessions", "keywords", "allowlist", "categories"] as Tab[]).map((key) => (
              <button key={key} type="button" role="tab" aria-selected={tab === key} className={tab === key ? "active" : ""} onClick={() => { setTab(key); setOffset(0); }}>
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
            <JsonInspector value={asJson(selected)} title="会话元数据" />
            {packetLoading ? <span>正在加载 Review packet…</span> : null}
            {packetError ? <ErrorNotice error={packetError} onRetry={() => void loadPacket(selected)} /> : null}
            {packet ? <JsonInspector value={packet} title="Review packet" /> : null}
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
  const [selectedCategories, setSelectedCategories] = useState<string[]>([]);
  const [severity, setSeverity] = useState("high");
  const [label, setLabel] = useState("");
  const [pending, setPending] = useState(false);
  const [error, setError] = useState<string | null>(null);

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
