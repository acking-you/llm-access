import { ArrowRight, CircleCheck, CircleHelp, CircleX, ShieldAlert } from "lucide-react";
import { CopyValue, Pill } from "./components";
import { type JsonObject } from "./model";
import { denialMetrics, denialRoute } from "./usage-review";

const format = new Intl.NumberFormat("zh-CN");
const pct = new Intl.NumberFormat("zh-CN", { style: "percent", maximumFractionDigits: 1 });

export function ReviewRouteSummary({ snapshot, loading }: { snapshot: JsonObject; loading: boolean }) {
  const stats = denialMetrics(snapshot);
  if (loading) return <p role="status">正在汇总当前筛选条件下的审核分流…</p>;
  if (!stats) return <p role="status">服务端未提供审核分流汇总。</p>;
  const { total, dispatched, succeeded, failed, stopped, unverified, reused, grok, limited } = stats;
  const parts = [
    { name: "转发完成", n: succeeded, icon: CircleCheck, tone: "success" },
    { name: "转发未完成", n: failed, icon: CircleX, tone: "destructive" },
    { name: "未转发", n: stopped, icon: ShieldAlert, tone: "warning" },
    { name: "状态未知", n: unverified, icon: CircleHelp, tone: "muted-foreground" },
  ];
  return <section className="review-route-stats" aria-label="审核分流汇总">
    <header>
      <h3>拒绝后的去向</h3>
      <span>共 <b>{format.format(total)}</b> 条，沿用已确认判定 <b>{format.format(reused)}</b> 条</span>
      <strong>转发完成率　{dispatched ? pct.format(succeeded / dispatched) : "—"}</strong>
    </header>
    <div className="review-route-meter" aria-hidden="true">
      {parts.filter(p => p.n).map(p => <i key={p.name} style={{ flexGrow: p.n, background: "var(--" + p.tone + ")" }} />)}
    </div>
    <div className="review-route-parts">
      {parts.map(({ name, n, icon: Icon, tone }) => <div key={name}>
        <Icon size={15} color={"var(--" + tone + ")"} aria-hidden="true" />
        <span>{name}</span><b>{format.format(n)}</b>
      </div>)}
    </div>
    <p>转发 {format.format(dispatched)} 条，其中 {format.format(grok)} 条发往 Grok Build。因限额跳过 {format.format(limited)} 条。按筛选范围跨页统计，每条请求只算一次。完成率仅计算已转发请求。</p>
  </section>;
}

export function ReviewRouteDetail({ event, diagnostics }: { event: JsonObject; diagnostics: JsonObject }) {
  const route = denialRoute(event, diagnostics);
  if (!route) return null;
  const { source, scoped, sent, known, receiver, success, model, count, label, tone, reason } = route;
  const outcome = success ? "响应完成" : sent ? "响应未完成" : known ? "本地停止" : "缺少发送证据";
  return <section aria-label="审核拒绝后的路由" className="review-route-detail">
    <header><h3>审核拒绝后的路由</h3><Pill tone={tone}>{label}</Pill></header>
    <div className="review-route-flow">
      <div><span>审核判定</span><b>{source}</b>{scoped && <small>{scoped}</small>}</div>
      <ArrowRight aria-hidden size={15} />
      <div><span>{sent ? "最后发送至" : "接收节点"}</span>
        <b>{receiver || (known ? "未发送" : "未知")}</b>{model && <small>{model}</small>}
      </div>
      <ArrowRight aria-hidden size={15} />
      <div><span>请求结果</span><b>{outcome}</b>
        <small>HTTP {String(event.status_code ?? "—")}{sent && " · 转发 " + count + " 次"}</small>
      </div>
    </div>
    <p>{reason}。{route.reused && "本次没有重复调用审核模型。"}
      {route.protectedNodes && "Kiro 主池和 Liftgate Claude 均跳过。"}
      {sent && "转发计数以网关发起请求为准，模型用量以回执为准。"}</p>
    {(route.eligible || route.excluded || route.node) && <dl>
      {route.eligible && <><dt>允许接收</dt><dd>{route.eligible}</dd></>}
      {route.excluded && <><dt>已排除</dt><dd>{route.excluded}</dd></>}
      {route.node && <><dt>目标节点</dt><dd>{route.node}</dd></>}
    </dl>}
    {route.reviewId && <div className="review-route-id"><span>审核 ID</span><CopyValue value={route.reviewId} label="审核 ID" /></div>}
  </section>;
}
