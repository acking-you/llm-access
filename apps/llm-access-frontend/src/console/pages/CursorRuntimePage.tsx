import { useCallback, useEffect, useState } from "react";
import { gatewayApi } from "../gateway-api";
import type { JsonObject } from "../model";
import { compactNumber, formatBytes, listAt, numberValue, pathValue, text } from "../model";
import {
  ErrorNotice,
  KeyValueGrid,
  PageHeader,
  Panel,
  Pill,
  RefreshButton,
  StatStrip,
} from "../components";

interface Snapshot {
  status: JsonObject;
  accounts: JsonObject;
  usage: JsonObject;
}

const EMPTY: Snapshot = { status: {}, accounts: {}, usage: {} };

export function CursorRuntimePage() {
  const [snapshot, setSnapshot] = useState<Snapshot>(EMPTY);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  const load = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      const [status, accounts, usage] = await Promise.all([
        gatewayApi.cursorStatus(),
        gatewayApi.cursorAccounts(),
        gatewayApi.cursorUsage(),
      ]);
      setSnapshot({ status, accounts, usage });
    } catch (loadError) {
      setError(loadError instanceof Error ? loadError.message : String(loadError));
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void load();
    const timer = window.setInterval(() => void load(), 15_000);
    return () => window.clearInterval(timer);
  }, [load]);

  const accounts = listAt(snapshot.accounts, "accounts");
  const protocol = text(snapshot.status.protocol, "cursor-agent-run");
  const usageStatus = text(snapshot.usage.status, "unknown");

  return (
    <>
      <PageHeader
        eyebrow="CURSOR"
        title="运行与账号池"
        description="Cursor AgentService/Run。账号池存在控制面 Postgres，官方用量和 live turn 走 llm-access-cursor，Usage 写入共用 journal。"
        meta={<><Pill tone="info">{protocol}</Pill><span>15 秒自动刷新</span></>}
        actions={<RefreshButton loading={loading} onClick={() => void load()} />}
      />

      {error ? <ErrorNotice error={error} onRetry={() => void load()} /> : null}

      <StatStrip
        loading={loading}
        items={[
          { label: "在途请求", value: compactNumber(numberValue(pathValue(snapshot.status, "live.active_requests"))), tone: "info" },
          { label: "近期完成", value: compactNumber(numberValue(pathValue(snapshot.status, "live.recent_requests"))) },
          { label: "账号数", value: compactNumber(accounts.length), hint: text(pathValue(snapshot.status, "account_usage")), tone: "warning" },
          { label: "进程 RSS", value: formatBytes(numberValue(pathValue(snapshot.status, "memory.rss_bytes"))) },
        ]}
      />

      <div className="console-split">
        <Panel title="Live Connect">
          <KeyValueGrid
            items={[
              { label: "协议", value: protocol },
              { label: "RPM", value: compactNumber(numberValue(pathValue(snapshot.status, "limiter.rpm_limit"))) },
              { label: "并发上限", value: compactNumber(numberValue(pathValue(snapshot.status, "limiter.prompt_max_concurrency"))) },
              { label: "当前并发", value: compactNumber(numberValue(pathValue(snapshot.status, "limiter.prompt_in_flight"))) },
              { label: "Journal", value: text(pathValue(snapshot.status, "journal.active_path"), "未启用") },
              { label: "Journal 失败", value: compactNumber(numberValue(pathValue(snapshot.status, "journal.write_failures"))) },
            ]}
          />
        </Panel>
        <Panel title="官方用量">
          <KeyValueGrid
            items={[
              { label: "状态", value: usageStatus },
              { label: "邮箱", value: text(snapshot.usage.email, "—") },
              { label: "套餐", value: text(snapshot.usage.membership, "—") },
              { label: "总用量", value: snapshot.usage.total_percent == null ? "—" : `${Number(snapshot.usage.total_percent).toFixed(1)}%` },
              { label: "Auto", value: snapshot.usage.auto_percent == null ? "—" : `${Number(snapshot.usage.auto_percent).toFixed(1)}%` },
              { label: "API", value: snapshot.usage.api_percent == null ? "—" : `${Number(snapshot.usage.api_percent).toFixed(1)}%` },
              { label: "摘要", value: text(snapshot.usage.header, text(pathValue(snapshot.status, "account_usage"))) },
              { label: "错误", value: text(snapshot.usage.error, "—") },
            ]}
          />
        </Panel>
      </div>

      <Panel title="账号池">
        {accounts.length === 0 ? (
          <p className="console-empty">还没有 Cursor 账号。本机 `~/.config/cursor/auth.json` 会在启动时作为默认登录态导入。</p>
        ) : (
          <div className="console-table-wrap">
            <table className="console-table">
              <thead>
                <tr>
                  <th>ID</th>
                  <th>标签</th>
                  <th>邮箱</th>
                  <th>来源</th>
                  <th>状态</th>
                </tr>
              </thead>
              <tbody>
                {accounts.map((row) => (
                  <tr key={text(row.id)}>
                    <td><code>{text(row.id)}</code></td>
                    <td>{text(row.label, "—")}</td>
                    <td>{text(row.email, "—")}</td>
                    <td>{text(row.source, "—")}</td>
                    <td>{row.active ? <Pill tone="success">active</Pill> : <Pill>standby</Pill>}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </Panel>
    </>
  );
}
