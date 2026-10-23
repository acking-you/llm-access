# Kiro 积分与输入 Token 保底

Kiro 未返回原始 tokenUsage 时，输入和缓存计数包含本地估算。为减少相近积分对应的输入估算偏低，在最终 Usage 汇总中加入可调整的积分曲线。它是计费估算策略，不代表恢复了上游真实 Token。

`kiro_cache_policy_json.credit_input_floor` 包含 `enabled`、`reference` 和 `model_curves`。每条模型曲线包含 `model`、`points`；点包含 `credits` 和 `input_tokens`。全局配置可在控制台运行设置的缓存策略中编辑，Key 的缓存策略覆盖可单独关闭或替换曲线。省略该字段的已有策略使用默认曲线；已有缓存参数保持原值。全局运行设置返回解析后的完整策略，便于查看和关闭默认值。配置保存后按现有配置同步机制用于后续请求，不回写历史 Usage。

默认参考是 **2026-10-22 00:00–24:00 UTC+8**，对应本次下游渠道审计的 Kiro Key。使用 14,545 条成功请求的最后一次原生 Kiro 尝试，排除失败、缺失积分、零积分及零输入样本。重试链按最终尝试的积分与输入配对，不把整条请求链积分套到最后一次输入。模型别名合并后有 7 条曲线。

初始积分区间为 `[0,0.1)`、`[0.1,0.25)`、`[0.25,0.5)`、`[0.5,1)`、`[1,2)`、`[2,4)`、`[4,8)`、`[8,+∞)`。相邻稀疏区间合并到每点至少 30 条，取积分中位数和完整输入中位数，用按样本数加权的单调回归处理不递增的输入中位数。曲线固定在该参考日，不自动滚动更新。

处理次序：

1. 执行原有输入估算、系统提示词偏移、小输入加权及每 Key 的缓存命中策略。
2. 用该次调用的有效积分查对应模型曲线，相邻点之间线性插值，向上取整。超过最后一点时保持末点下限，不外推。模型未配置、积分缺失/非正数、输入为零或功能关闭时跳过。
3. 输入低于下限才提高，保底目标受当前模型上下文窗口限制；已有输入高于窗口时不下调。此下限独立于 `minimum_cache_hit_rate.max_input_growth_multiplier`，后者只约束之前的最低命中率调整阶段。
4. 缓存读与非缓存输入按原比例放大；缓存读向上取整，单次命中率不会降低，误差小于一个 Token。输出和积分不变，Anthropic 缓存创建拆分继续使用当前 Key 策略。

流式最终 `message_delta.usage`、非流式 `usage`、Usage 日志及网关计费共用汇总函数。原始上游计数仍保留在 `kiro_runtime_token_usage`；触发保底的请求增加 `kiro_credit_input_floor`，包含参考说明、积分、查表下限、窗口限制后的下限、调整前后缓存/非缓存输入。控制台 Usage 显示积分保底标识。

每条请求的缓存比例保持原值；由于不同请求增长幅度不同，整日按 Token 加权的缓存命中率可能变化。这个下限策略也不会强行复刻昨天的请求分布，或保证每日额度与积分同比相同。

重新校准（导出文件和结果保存在仓库外）：

```sh
python3 scripts/calibrate_kiro_input_floor.py /tmp/usage-export.json \
  --key-name YOUR_KEY_NAME --reference 'YYYY-MM-DD UTC+8; input P50' \
  --output /tmp/input-floor-policy.json --report /tmp/input-floor-report.json
```

脚本使用既有审计导出的根记录及有序 `attempts`，仅读取本地文件。审阅样本和曲线后，将输出作为 `credit_input_floor` 保存。关闭单 Key 保底的部分覆盖为 `{"credit_input_floor":{"enabled":false}}`；其他覆盖字段仍可照常并存。

`credit_input_floor_replay` example 可离线调用实际 Rust 保底函数，输入是匿名样本数组（`model`、`credit_usage`、`credit_usage_missing`、`input_uncached_tokens`、`input_cached_tokens`），输出逐行调整结果。HTTP 回归用例覆盖流式与非流式、开关、Key 命中率与原始上游计数保留。
