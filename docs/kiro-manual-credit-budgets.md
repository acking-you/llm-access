# Kiro 手动额度的积分扣减

`manual_usage_limit` 设置网关累计积分预算。设置后，余额和路由使用：

```text
current_usage = 该账号在网关中已明确计量的累计 credits
remaining = max(manual_usage_limit - current_usage, 0)
```

旧实现只覆盖上限，仍减去上游余额接口的 `current_usage`。上游接口不更新时，网关即使收到请求级积分计量，剩余额度也不会扣除。

账号预算现在使用 `llm_account_model_usage_rollups` 的 `credit_total`，随用量批次提交累计，与 Key 的总消耗分开归属。跨账号请求沿用 `request_accounting.accounts` 的实际账号归属；不会把整个 Key 或整个重试链的积分复制给最终账号。批次标记和积分更新在同一 PostgreSQL 事务中提交，重复回放不会重复扣减。账号累计统计不受 Usage 分析记录保留期限影响。

上游原始用量保留为 `balance.upstream_current_usage`。状态刷新重新读取持久化积分计数，然后更新同一份账号余额和路由缓存；不会用冻结的上游用量覆盖本地累计。缓存发布按账号串行读取最新的已提交状态，避免并发刷新时旧值覆盖新积分。未设置手动额度的账号继续使用上游余额，清空手动额度会恢复上游用量和上限。网关累计预算不会随上游月度重置自动清零。

以下字段用于说明数据完整性：

| 字段 | 含义 |
| --- | --- |
| `balance.local_credit_usage` | 已明确计量的累计积分 |
| `balance.local_credit_missing_events` | 缺少可靠积分计量的请求数 |
| `balance.local_credit_history_complete` | 旧格式日志之前的积分历史是否已核对回填 |

缺少计量或历史不完整时，已用是下限，剩余是上限。控制台显示 `≥` / `≤` 及说明，并在保留两位小数时向边界外取整。不得把缺失积分当作免费请求，也不从 token 数猜测上游积分。

## 迁移与发布

PostgreSQL 迁移 **124** 增加账号积分与完整性字段。旧账号模型行初始标记历史不完整；新格式批次保留是否记录了账号积分，读取旧批次不会伪造完整历史。

原始 Usage 日志和控制面回放日志均使用显式 **V3** 格式，保留 V1/V2 读取能力。V1/V2 的位置编码未修改。旧版本 worker 无法读取 V3，因此本次 API 与 usage worker 必须协调升级，在恢复流量前确保两者均为新版本；控制台需要更新前端资源。

已有手动预算账号需要一次积分回填。按维护流程暂停新请求、处理完在途请求，确保旧 Usage 与控制面日志均已消费，并暂停相关写入，再生成最终历史快照和执行回填。不要重放 Key 或 token 统计来补积分。

历史导出使用当前云端 Usage 数据，按账号、固定半开时间范围、完整分页读取逐笔记录。积分由逐笔记录重新汇总，不能依赖可能不完整的分析目录汇总值。导出结构如下；`coverage_complete` 仅在账号创建以来的全部历史均可核对时设为 `true`，默认按不完整处理：

```json
{
  "summary": {"account": "example", "start_ms": 0, "end_ms": 2000, "rows": 1},
  "coverage_complete": false,
  "events": [{
    "id": "event-id", "account_name": "example", "created_at": 1000,
    "model": "claude-opus-5.5", "mapped_model": null,
    "credit_usage": 0.25, "credit_usage_missing": false,
    "credit_accounts": [{"provider_type": "kiro", "account_name": "example"}]
  }]
}
```

使用准备工具生成可审查的 SQL。工具不连接数据库，输出文件应留在私有目录：

```bash
python3 scripts/prepare_kiro_credit_reconciliation.py \
  --input /private/account-usage.json \
  --output /private/account-credit-bootstrap.sql
```

`credit_accounts` 必须从每条原始记录的 `request_accounting.accounts` 提取账号与 provider；没有该结构时，使用该事件本身的归属。涉及其他账号的聚合积分无法直接全部归给本号，准备工具将其标为计量未完整归属，不猜测拆分。

SQL 保留 token、价格和批次标记。旧格式的单条积分可能包含同账号的辅助模型调用，因此历史累计金额写入无 token 的 `(unknown)` 模型行，避免伪造历史模型拆分；新请求继续按真实模型累计。它锁定账号和现有统计，拒绝存在更新请求或积分已发生变化的快照，重复执行同一快照保持幂等。执行前仍必须确保旧写入已停止、日志已处理完毕，以免旧待处理批次跨越回填边界。

迁移后，通过已有维护连接执行准备好的 SQL。将连接凭据交给 libpq 环境变量或私有 service 配置，不把数据库密码放入命令行：

```bash
psql -X -v ON_ERROR_STOP=1 -f /private/account-credit-bootstrap.sql
```

完成后启动同版本 API 与 usage worker，刷新账号余额，确认本地积分、上游快照、手动预算与历史完整性，再核对真实流量的新积分增量和剩余扣减。账号代理、并发及 Key 的路由配置不属于此次迁移。
