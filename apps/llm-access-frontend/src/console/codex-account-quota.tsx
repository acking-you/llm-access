import { KeyValueGrid, Pill, ProgressBar } from "./components";
import { quotaResetTime, quotaWindowLabel, snapshotTime } from "./codex-account-snapshot";
import { compactNumber, formatPercent, isObject, listAt, numberValue, pathValue, text, type JsonObject } from "./model";

export function CodexAccountQuota({ account }: { account: JsonObject }) {
  const buckets = listAt(account, "rate_limit_buckets");
  return <section className="console-account-section">
    <div className="console-section-head"><h3>限额与订阅快照</h3>{account.status !== "active" ? <Pill tone="warning">已停用 · 保留最后快照</Pill> : null}</div>
    <p className="small">额度最后成功刷新：{snapshotTime(account.last_usage_success_at)}。时间按浏览器所在时区显示。</p>
    {buckets.length ? buckets.map((bucket, index) => <div key={`${text(bucket.limit_id)}-${index}`}>
      <h4>{text(bucket.display_name, text(bucket.limit_name, text(bucket.limit_id, "账号额度")))}</h4>
      <div className="console-quota-grid">
        {(["primary", "secondary"] as const).map((key) => {
          const window = bucket[key];
          if (!isObject(window)) return null;
          return <div key={key}>
            <span><b>{quotaWindowLabel(window.window_duration_mins, key === "primary" ? "主窗口" : "次窗口")}</b><strong>{formatPercent(window.remaining_percent)}</strong></span>
            <ProgressBar value={numberValue(window.remaining_percent)} tone={key === "primary" ? undefined : "info"} />
            <small>下次重置：{snapshotTime(quotaResetTime(window))}</small>
          </div>;
        })}
      </div>
    </div>) : <div className="console-quota-grid">
      {(["primary", "secondary"] as const).map((key) => <div key={key}>
        <span><b>{key === "primary" ? "主窗口" : "次窗口"}</b><strong>{formatPercent(account[`${key}_remaining_percent`])}</strong></span>
        <small>下次重置：未提供</small>
      </div>)}
    </div>}
    <KeyValueGrid items={[
      { label: "Reset Credits", value: compactNumber(account.rate_limit_reset_credits_available) },
      { label: "额度档位", value: text(account.route_weight_tier, "auto") },
      { label: "订阅有效至", value: snapshotTime(pathValue(account, "subscription.active_until")) },
      { label: "本期订阅开始", value: snapshotTime(pathValue(account, "subscription.active_start")) },
      { label: "订阅信息检查时间", value: snapshotTime(pathValue(account, "subscription.last_checked_at")) },
    ]} />
    <p className="small">订阅有效期来自上游记录；上游未提供下次自动扣款时间。</p>
  </section>;
}
