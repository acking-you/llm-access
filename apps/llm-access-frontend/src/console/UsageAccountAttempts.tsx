import { Pill } from "./components";
import { asObject, text, type JsonObject } from "./model";
import { usageDiagnostics } from "./usage-chain";

const reasons: Record<string, string> = {
  first_available_model_allowance: "选中账号",
  model_allowance_fallback: "选用该账号的其他模型额度",
  account_pool_exhausted_model_fallback: "前一轮账号已尝试，进入下一模型轮次",
  model_allowance_exhausted: "跳过：模型额度已耗尽",
  account_admission_rejected: "跳过：账号并发或频率限制",
  account_model_pool_exhausted: "账号与模型候选已全部耗尽",
  grok_balance_exhausted: "Grok 确认余额耗尽",
  grok_balance_cooldown: "Grok 余额冷却中",
  grok_balance_checking: "已有请求在确认 Grok 余额",
};

export function UsageAccountAttempts({ detail }: { detail: JsonObject }) {
  const records = usageDiagnostics(detail).transport_attempts;
  if (!Array.isArray(records) || !records.length) return null;
  return <section className="console-usage-section" aria-label="账号池尝试与换号记录">
    <div className="console-section-head"><h3>账号池尝试与换号记录</h3><Pill tone="neutral">{records.length} 步</Pill></div>
    <p className="console-muted">按执行顺序记录选中、跳过和失败换号；所有尝试共用当前 Usage ID。</p>
    <ol className="console-fallback-route-list">
      {records.map((record, index) => {
        const row = asObject(record);
        const reason = text(row.reason, "");
        const exhausted = reason === "account_model_pool_exhausted";
        const code = Number(row.status_code ?? 0);
        const stepClass = exhausted || code >= 400 ? "failure" : reason === "first_available_model_allowance" ? "success" : "";
        return <li className={`console-fallback-route-step ${stepClass}`} key={index}>
          <div className="console-fallback-route-marker">{index + 1}</div>
          <div className="console-fallback-route-body">
            <header>
              <strong>{reasons[reason] || (row.retry_scope ? "失败后继续重试" : reason || "路由记录")}</strong>
              {row.status_code ? <Pill tone="warning">HTTP {text(row.status_code)}</Pill> : null}
              {row.sent_to_upstream === false && <Pill tone="neutral">未发送</Pill>}
            </header>
            {row.account_name ? <p className="mono">账号：{text(row.account_name)} · 模型：{text(row.model)}</p> : null}
            {row.error ? <p>{text(row.error)}</p> : null}
            {(reason === "grok_balance_exhausted" || reason === "grok_balance_cooldown") && typeof row.retry_after_seconds === "number" && <p>当时距下次可尝试还有 {row.retry_after_seconds} 秒</p>}
            {exhausted ? <p>已尝试 {text(row.selected_pairs)} 个账号与模型组合；账号：{Array.isArray(row.selected_accounts) ? row.selected_accounts.map(String).join("、") || "无" : "未记录"}</p> : null}
          </div>
        </li>;
      })}
    </ol>
    <p className="mono">最终账号：{text(detail.account_name)} · 模型：{text(detail.mapped_model, text(detail.model))} · HTTP {text(detail.status_code)}</p>
  </section>;
}
