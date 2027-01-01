import { ArrowDown, ArrowUp, ArrowUpRight, Check, ChevronDown, CircleStop, Coins, Copy, KeyRound, MessageSquarePlus, MessagesSquare, RefreshCw, RotateCcw, ShieldCheck, Sparkles } from "lucide-react";
import { useEffect, useRef, useState } from "react";
import { ErrorNotice, LoadingBlock } from "../components";
import { gatewayApi } from "../gateway-api";
import { chatSize, preferredKey, type ChatInput, type ChatKey, type ChatModels, type ChatUpdate } from "../chat-stream";
import "./chat.css";

type Turn = {
  prompt: string;
  answer: string;
  usageId?: string;
  first?: number;
  elapsed?: number;
  output?: number;
  stop?: string;
  state: "pending" | "done" | "stopped" | "failed";
  error?: string;
};
const latency = (ms: number) => ms < 1000 ? Math.round(ms) + " ms" : (ms / 1000).toFixed(1) + " s";

function Answer({ turn, retry }: { turn: Turn; retry?: () => void }) {
  const [copy, setCopy] = useState("");
  useEffect(() => {
    if (!copy) return;
    const timer = window.setTimeout(() => setCopy(""), 1800);
    return () => window.clearTimeout(timer);
  }, [copy]);
  const pending = turn.state === "pending";
  return <article className="kt-turn">
    <div className="kt-question">{turn.prompt}</div>
    <div className="kt-answer">
      <span className="kt-mark"><Sparkles size={16} /></span>
      <div>
        <div className="kt-content" dir="auto">{turn.answer}{pending && (turn.answer ? <i className="kt-cursor" /> : <span className="kt-wait" role="status">正在等待回复…</span>)}</div>
        {turn.state === "stopped" && <div className="kt-hint">已停止，下一轮不会带上这次未完成的消息。</div>}
        {turn.error && <div role="alert" className="kt-error">{turn.error}</div>}
        {turn.stop === "max_tokens" && <div className="kt-hint">本次回复已达到输出上限。</div>}
        {!pending && <div className="kt-stats">
          {turn.first !== undefined && <span>首字 {latency(turn.first)}</span>}
          {turn.elapsed !== undefined && <span>耗时 {latency(turn.elapsed)}</span>}
          {turn.output !== undefined && turn.output > 0 && <span>{turn.output.toLocaleString()} tokens</span>}
          {turn.usageId && <a href={"/console/usage?usage_id=" + encodeURIComponent(turn.usageId) + "&source=all"} target="_blank" rel="noreferrer">查看 Usage <ArrowUpRight size={12}/></a>}
          {turn.answer && <button className="ghost" type="button" aria-label="复制回复" onClick={() => void navigator.clipboard.writeText(turn.answer).then(() => setCopy("已复制"), () => setCopy("请手动复制"))}>
            {copy === "已复制" ? <Check size={13}/> : <Copy size={13}/>}{copy}</button>}
          {retry && <button className="ghost" type="button" onClick={retry}><RotateCcw size={13}/>重新编辑</button>}
        </div>}
      </div>
    </div>
  </article>;
}

export default function ChatPage() {
  const [keys, setKeys] = useState<ChatKey[]>();
  const [keyId, setKeyId] = useState("");
  const [catalog, setCatalog] = useState<ChatModels>();
  const [model, setModel] = useState("");
  const [refresh, setRefresh] = useState(0);
  const [reload, setReload] = useState(0);
  const [error, setError] = useState("");
  const [draft, setDraft] = useState("");
  const [turns, setTurns] = useState<Turn[]>([]);
  const [sending, setSending] = useState(false);
  const [notice, setNotice] = useState("");
  const [pinned, setPinned] = useState(true);
  const target = useRef<HTMLTextAreaElement>(null);
  const history = useRef<HTMLDivElement>(null);
  const ongoing = useRef<AbortController | null>(null);
  const requested = useRef(new URLSearchParams(location.search).get("key"));
  const key = keys?.find(k => k.id === keyId);
  const current = catalog?.models.find(m => m.id === model);
  const ready = !!key?.available && !!current && !error;
  const waiting = !error && (!keys || (keyId && !catalog));

  useEffect(() => {
    const abort = new AbortController();
    setError("");
    void Promise.resolve().then(() => {
      abort.signal.throwIfAborted();
      return gatewayApi.chatKeys(abort.signal);
    }).then(items => {
      if (abort.signal.aborted) return;
      setKeys(items);
      setKeyId(preferredKey(items,requested.current));
    }).catch(() => { if (!abort.signal.aborted) setError("无法读取对话 Key，请检查管理连接。"); });
    return () => abort.abort();
  }, [refresh]);

  useEffect(() => {
    if (!keyId) return;
    const abort = new AbortController();
    setError("");
    void Promise.resolve().then(() => {
      abort.signal.throwIfAborted();
      return gatewayApi.chatModels(keyId, abort.signal);
    }).then(data => {
      if (abort.signal.aborted) return;
      setCatalog(data);
      setModel((data.models.find(m => m.default) ?? data.models[0])?.id ?? "");
    }).catch(() => { if (!abort.signal.aborted) setError("这个 Key 的模型目录暂时不可用。"); });
    return () => abort.abort();
  }, [keyId, reload]);

  useEffect(() => () => {
    ongoing.current?.abort();
    ongoing.current = null;
  }, []);
  useEffect(() => {
    const area = target.current;
    if (area) {
      area.style.height = "auto";
      area.style.height = Math.min(174,area.scrollHeight) + "px";
    }
  }, [draft]);
  useEffect(() => {
    if (pinned && history.current) history.current.scrollTop = history.current.scrollHeight;
  }, [turns, pinned]);

  function clear() {
    setDraft(""); setTurns([]); setNotice(""); setPinned(true);
  }
  function changeKey(id: string) {
    if (ongoing.current || keyId === id) return;
    clear(); setError(""); setCatalog(undefined); setModel(""); setKeyId(id); requested.current = id;
    const url = new URL(window.location.href);
    url.searchParams.delete("key");
    window.history.replaceState({}, "", url);
  }
  function retry() {
    if (keyId) setReload(v => v+1);
    else setRefresh(v => v+1);
  }

  async function send() {
    if (!ready || ongoing.current || !draft.trim()) return;
    const prompt = draft.trim();
    const body: ChatInput = {
      key_id: keyId, model,
      messages: turns.filter(t => t.state === "done").flatMap(t => [
        {role:"user" as const, content:t.prompt}, {role:"assistant" as const, content:t.answer},
      ]).concat([{role:"user",content:prompt}]),
    };
    if (turns.length >= 64 || body.messages.length > 127 || chatSize(body) > 512 * 1024) {
      setNotice("对话已超过 64 轮或 512 KiB。请缩短输入，或新建对话。");
      return;
    }
    const controller = new AbortController();
    ongoing.current = controller;
    setNotice(""); setDraft(""); setSending(true); setPinned(true);
    const started = performance.now();
    const row: Turn = { prompt, answer: "", state:"pending" };
    const publish = () => { if (ongoing.current === controller) setTurns([...turns,{...row}]); };
    publish();
    let frame = 0;
    function receive(update: ChatUpdate) {
      if (ongoing.current !== controller || controller.signal.aborted) return;
      if (update.usageId) row.usageId = update.usageId;
      if (update.text) {
        row.first ??= performance.now() - started;
        row.answer += update.text;
      }
      if (update.output !== undefined) row.output = update.output;
      if (update.stop) row.stop = update.stop;
      if (!frame) frame = requestAnimationFrame(() => { frame=0; publish(); });
    }
    try {
      await gatewayApi.chatTurn(body, controller.signal, receive);
      row.state = controller.signal.aborted ? "stopped" : "done";
    } catch (e) {
      if (controller.signal.aborted) row.state = "stopped";
      else {
        row.state = "failed";
        row.error = e instanceof Error && !(e instanceof SyntaxError) ? e.message : "无法读取模型回复";
      }
    } finally {
      cancelAnimationFrame(frame);
      if (ongoing.current === controller) {
        row.elapsed = performance.now()-started;
        publish(); setSending(false); ongoing.current = null;
        target.current?.focus({preventScroll:true});
      }
    }
  }

  return <div className="kt-page">
    <header className="kt-header">
      <div><span className="console-page-eyebrow">KIRO · CHAT</span><h1 className="console-page-title">模型对话</h1></div>
      <div className="kt-actions">
        <a href="/console/kiro/credits"><Coins size={15}/>积分看板</a>
        <button type="button" onClick={() => { clear(); target.current?.focus(); }} disabled={sending || (!turns.length && !draft)}><MessageSquarePlus size={15}/>新建对话</button>
      </div>
    </header>
    <div className="kt-desk">
      <div className="kt-controls">
        <label><KeyRound size={15}/><span>Key</span>
          <select aria-label="对话 Key" value={keyId} disabled={sending || !keys?.length} onChange={e => changeKey(e.target.value)}>
            <option value="" disabled>{!keys ? "读取中…" : "选择已启用的 Key"}</option>
            {[false,true].map(reviewer => {
              const items = keys?.filter(k => k.reviewer === reviewer);
              return !!items?.length && <optgroup label={reviewer ? "内部审核 Key" : "业务 Key"} key={String(reviewer)}>
                {items.map(k => <option key={k.id} value={k.id} disabled={!k.available}>{k.name || "未命名"} · {k.id.slice(-6)}{!k.available && " · 额度用尽"}</option>)}
              </optgroup>;
            })}
          </select><ChevronDown size={14}/>
        </label>
        <label><Sparkles size={15}/><span>模型</span>
          <select aria-label="对话模型" value={model} disabled={sending || !catalog?.models.length} onChange={e => { clear(); setModel(e.target.value); }}>
            {!current && <option value="" disabled>{!keyId ? "请先选择 Key" : catalog ? "暂无模型" : "读取模型目录…"}</option>}
            {catalog?.models.map(m => <option key={m.id} value={m.id}>{m.id}{m.default && " · 默认"}</option>)}
          </select><ChevronDown size={14}/>
        </label>
      </div>
      {key?.reviewer && <div className="kt-review"><ShieldCheck size={15}/>正在使用内部审核 Key，发送将占用它的额度。</div>}
      <div className="kt-history" ref={history} onScroll={e => {
        const el=e.currentTarget;
        setPinned(el.scrollHeight-el.scrollTop-el.clientHeight < 48);
      }}>
        {error ? <ErrorNotice error={error} onRetry={retry}/> :
          waiting ? <LoadingBlock label="正在读取 Key 与模型目录"/> :
          !keys?.length ? <div className="kt-empty"><KeyRound size={28}/><h2>暂无启用的 Kiro Key</h2><a href="/console/kiro/keys">管理访问密钥 <ArrowUpRight size={14}/></a></div> :
          !key ? <div className="kt-empty"><KeyRound size={28}/><h2>请选择一个可用的 Key</h2><p>{requested.current ? "原 Key 不可用，未自动切换到其他 Key。" : "内部审核 Key 需要手动选择。"}</p></div> :
          !current ? <div className="kt-empty"><h2>暂时没有可选模型</h2><button onClick={retry}><RefreshCw size={14}/>重新读取目录</button></div> :
          !turns.length ?
            <div className="kt-empty">
              <div className="kt-emblem"><MessagesSquare size={29} strokeWidth={1.55}/></div>
              <h2>和 {current.name || current.id} 对话</h2>
              <div className="kt-specs">
                <span>{catalog?.observed ? "Key 目录" : "网关模型目录"}</span>
                {!!current.context_window && <span>{Math.round(current.context_window/1000)}K 上下文</span>}
                {!!current.multiplier && <span>{current.multiplier}× 积分倍率</span>}
              </div>
              <p>沿用所选 Key 的审核、限流和回退设置。<br/>切换 Key 或模型会新建对话。</p>
            </div> :
            <div className="kt-transcript" aria-label="对话记录">
              {turns.map((turn,i) => <Answer key={i} turn={turn}
                retry={!sending && !draft && turn.state !== "done" ? () => { setDraft(turn.prompt); target.current?.focus(); } : undefined} />)}
            </div>
        }
      </div>
      <div className="kt-footer">
        {!pinned && <button className="kt-latest" type="button" onClick={() => setPinned(true)}><ArrowDown size={14}/>回到底部</button>}
        {notice && <p role="alert" className="kt-error">{notice}</p>}
        <form className="kt-compose" onSubmit={e => { e.preventDefault(); void send(); }}>
          <textarea ref={target} rows={1} aria-label="输入消息" placeholder={sending ? "可以先写下下一条消息…" : "输入消息…"} value={draft} disabled={!ready}
            onChange={e => {setNotice(""); setDraft(e.target.value);}}
            onKeyDown={e => {
              if (e.key === "Enter" && !e.shiftKey && !e.nativeEvent.isComposing && e.keyCode !== 229) {
                e.preventDefault(); if (!sending && !e.repeat) void send();
              }
            }}/>
          <div>
            <span>{sending ? "正在回复" : "Enter 发送 · Shift + Enter 换行"}</span>
            {sending ? <button key="stop" type="button" onClick={() => ongoing.current?.abort()}><CircleStop size={16}/>停止</button> :
              <button key="send" type="submit" className="primary" disabled={!ready || !draft.trim()}><ArrowUp size={16}/>发送</button>}
          </div>
        </form>
        <p>发送会消耗所选 Key 的额度，并按网关配置写入 Usage。页面不保存聊天记录。</p>
      </div>
    </div>
  </div>;
}
