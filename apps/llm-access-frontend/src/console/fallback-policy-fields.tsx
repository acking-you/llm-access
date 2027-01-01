import type { ReactNode } from "react";
import {
  parseStatusCodes,
  type NodePolicy,
  type RouteNode,
} from "./fallback-graph";

export type StatusDraft = Partial<
  Record<"retry_statuses" | "fallback_statuses", string>
>;

export function Field({
  label,
  children,
  hint,
}: {
  label: string;
  children: ReactNode;
  hint?: string;
}) {
  return (
    <label className="fb-field">
      <span>{label}</span>
      {children}
      {hint && <small>{hint}</small>}
    </label>
  );
}
export function NumberField({
  label,
  value,
  onChange,
  min = 0,
  max = 1000000,
  placeholder,
  hint,
}: {
  label: string;
  value: number | null;
  onChange: (value: number | null) => void;
  min?: number;
  max?: number;
  placeholder?: string;
  hint?: string;
}) {
  return (
    <Field label={label} hint={hint}>
      <input
        className="fb-mono-input"
        aria-label={label}
        type="number"
        min={min}
        max={max}
        step="1"
        value={value ?? ""}
        placeholder={placeholder}
        onChange={(event) =>
          onChange(
            event.target.value === "" ? null : Number(event.target.value),
          )
        }
      />
    </Field>
  );
}

export function NodePolicyFields({
  node,
  onChange,
  drafts,
  onStatusChange,
}: {
  node: RouteNode;
  onChange: (patch: Partial<NodePolicy>) => void;
  drafts: StatusDraft;
  onStatusChange: (field: keyof StatusDraft, value: string) => void;
}) {
  return (
    <>
      {node.provider_type !== "kiro" && <fieldset className="fb-review-switches">
        <legend>接收审核回退</legend>
        <label className="fb-toggle">
          <input type="checkbox" checked={node.policy.allow_moderation_fallback}
            onChange={event => onChange({ allow_moderation_fallback: event.target.checked })} />
          允许不合规内容回退
        </label>
        <small>仅接收本次复审拒绝或沿用已确认判定的请求。需打开 Key 的拒绝后转发。入口审核决定是否进行新的复审。</small>
        <label className="fb-toggle">
          <input type="checkbox" checked={node.policy.allow_thinking_guard_fallback}
            onChange={event => onChange({ allow_thinking_guard_fallback: event.target.checked })} />
          允许 Thinking Guard 回退
        </label>
        <small>仅用于 Thinking Guard 的明确判定。内容审核拒绝由上方开关控制。</small>
      </fieldset>}
      <Field label="思考等级">
        <select
          aria-label="节点思考等级"
          value={node.policy.reasoning_effort ?? ""}
          onChange={(event) =>
            onChange({ reasoning_effort: event.target.value || null })
          }
        >
          <option value="">
            {node.provider_type === "custom" ? "保留请求参数" : "继承 Key 策略"}
          </option>
          {["low", "medium", "high", "xhigh", "max"].map((effort) => (
            <option key={effort}>{effort}</option>
          ))}
        </select>
      </Field>
      <NumberField
        label="节点额外重试次数"
        value={node.policy.retries}
        max={5}
        hint="不含首次调用。节点内每条候选路由独立重试，账号由所选渠道的号池选择。"
        onChange={(retries) => onChange({ retries: retries ?? 0 })}
      />
      <NumberField
        label="重试间隔（毫秒）"
        value={node.policy.retry_delay_ms}
        max={60000}
        onChange={(retry_delay_ms) =>
          onChange({ retry_delay_ms: retry_delay_ms ?? 0 })
        }
      />
      <label className="fb-toggle">
        <input
          type="checkbox"
          checked={node.policy.exponential_backoff}
          onChange={(event) =>
            onChange({ exponential_backoff: event.target.checked })
          }
        />
        指数退避，上限 60 秒
      </label>
      <NumberField
        label="响应头超时（秒）"
        value={node.policy.headers_timeout_seconds}
        min={1}
        max={600}
        placeholder="继承渠道 / 不额外限制"
        hint="限制当前节点整次调用等待响应头的时间。"
        onChange={(headers_timeout_seconds) =>
          onChange({ headers_timeout_seconds })
        }
      />
      <NumberField
        label="正文空闲超时（秒）"
        value={node.policy.body_idle_timeout_seconds}
        min={1}
        max={3600}
        onChange={(body_idle_timeout_seconds) =>
          onChange({
            body_idle_timeout_seconds: body_idle_timeout_seconds ?? 300,
          })
        }
      />
      <NumberField
        label="节点总耗时预算（秒）"
        value={node.policy.total_timeout_seconds}
        min={1}
        max={3600}
        placeholder="不额外限制"
        hint="包含重试、等待和正文读取。"
        onChange={(total_timeout_seconds) =>
          onChange({ total_timeout_seconds })
        }
      />
      <StatusCodes
        label="允许重试的状态码"
        value={drafts.retry_statuses ?? node.policy.retry_statuses.join(", ")}
        onChange={(value) => onStatusChange("retry_statuses", value)}
      />
      <StatusCodes
        label="允许切换下一节点的状态码"
        value={
          drafts.fallback_statuses ?? node.policy.fallback_statuses.join(", ")
        }
        hint="留空允许所有上游失败切换；客户端取消始终结束请求。"
        onChange={(value) => onStatusChange("fallback_statuses", value)}
      />
    </>
  );
}

function StatusCodes({
  label,
  value,
  onChange,
  hint,
}: {
  label: string;
  value: string;
  onChange: (value: string) => void;
  hint?: string;
}) {
  // Keep invalid text visible and block application, including after a tab or
  // node switch. Never silently replace a mistyped policy with the old value.
  return (
    <Field label={label} hint={hint}>
      <input
        className="fb-mono-input"
        aria-label={label}
        value={value}
        aria-invalid={parseStatusCodes(value) === null}
        placeholder="例如 429, 502, 503, 504"
        onChange={(event) => onChange(event.target.value)}
      />
    </Field>
  );
}
