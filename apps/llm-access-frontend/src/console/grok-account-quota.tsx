import { Pill, ProgressBar } from "./components";
import { accountPlanName, grokQuotaState } from "./grok-account-snapshot";
import { formatPercent, formatTime, type JsonObject } from "./model";

export function GrokAccountQuota({ account, detail = false }: { account: JsonObject; detail?: boolean }) {
  const state = grokQuotaState(account);
  const current = state.kind === "reported";
  const remainingPrefix = current ? `${state.remainingLabel} ` : `上次记录${state.remainingLabel} `;
  return <div className="grok-account-quota">
    <div><Pill tone={state.tone}>{state.label}</Pill></div>
    {state.remainingPercent !== null ? <strong className="tabular">
      {remainingPrefix}{formatPercent(state.remainingPercent)}
    </strong> : null}
    {state.nextResetMs !== null ? <small>下次刷新：{formatTime(state.nextResetMs)}</small> : null}
    {!detail ? <small>{accountPlanName(account)}</small> : <>
      {current && state.remainingPercent !== null ? <ProgressBar value={state.remainingPercent} tone={state.tone} /> : null}
      <p className="small muted">{state.description}</p>
      <small>快照更新时间：{formatTime(account.upstream_snapshot_at_ms)}</small>
    </>}
  </div>;
}
