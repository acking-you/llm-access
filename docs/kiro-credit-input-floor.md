# Kiro 积分与输入 Token 保底

Kiro 未返回原始 tokenUsage 时，输入和缓存计数包含本地估算。为减少相近积分对应的输入估算偏低，在最终 Usage 汇总中加入可调整的积分曲线。它是计费估算策略，不代表恢复了上游真实 Token。

`kiro_cache_policy_json.credit_input_floor` 包含 `enabled`、`reference`、`max_input_growth_multiplier`、`small_request_burst` 和 `model_curves`。每条模型曲线包含 `model`、`points`；点包含 `credits` 和 `input_tokens`。全局配置可在控制台运行设置的缓存策略中编辑，Key 的缓存策略覆盖可单独关闭、调整倍率、调整小请求规则或替换曲线。省略该字段的已有策略使用默认曲线；省略倍率使用 **3**（普通请求最多增加 200%）。倍率必须为 1 至 10 的有限数字，设为 1 时普通请求不增加输入，仍可由小请求规则取消倍率限制。已有缓存参数保持原值。全局运行设置返回解析后的完整策略，便于查看和关闭默认值。配置保存后按现有配置同步机制用于后续请求，不回写历史 Usage。

默认参考是 **2026-10-22 00:00–24:00 UTC+8**，对应本次下游渠道审计的 Kiro Key。使用 14,545 条成功请求的最后一次原生 Kiro 尝试，排除失败、缺失积分、零积分及零输入样本。重试链按最终尝试的积分与输入配对，不把整条请求链积分套到最后一次输入。模型别名合并后有 7 条曲线。

初始积分区间为 `[0,0.1)`、`[0.1,0.25)`、`[0.25,0.5)`、`[0.5,1)`、`[1,2)`、`[2,4)`、`[4,8)`、`[8,+∞)`。相邻稀疏区间合并到每点至少 30 条，取积分中位数和完整输入中位数，用按样本数加权的单调回归处理不递增的输入中位数。曲线固定在该参考日，不自动滚动更新。

处理次序：

1. 执行原有输入估算、系统提示词偏移、小输入加权及每 Key 的缓存命中策略。
2. 用该次调用的有效积分查对应模型曲线，相邻点之间线性插值，向上取整。超过最后一点时保持末点下限，不外推。模型未配置、积分缺失/非正数、输入为零或功能关闭时跳过。
3. 记步骤 1 的完整输入为 `B`、曲线参考值为 `F`、最大增长倍率为 `M`、模型窗口为 `W`，最终输入为 `max(B, min(F, floor(B × M), W))`。仅在输入低于目标时提高；倍率及窗口上限优先于参考值，不为补足曲线而突破上限，已有输入高于窗口时不下调。此倍率约束新增积分调整，以已有 Key 策略的结果为基准；`minimum_cache_hit_rate.max_input_growth_multiplier` 仍只约束之前的最低命中率调整阶段。每次汇总从原始 Usage 输入重新计算，不能把已调整结果再次输入积分保底阶段。
4. 缓存读与非缓存输入按原比例放大；缓存读向上取整，单次命中率不会降低，误差小于一个 Token。输出和积分不变，Anthropic 缓存创建拆分继续使用当前 Key 策略。

高频小请求是步骤 3 的倍率例外，默认 `small_request_burst = {"enabled":true,"max_input_tokens":3000,"request_threshold":5}`。这里“小请求”指保底前的完整输入 `B`（含缓存）为 1 至 3,000 Token。每个 Key 独立统计滚动 300 秒内成功完成且具有有效积分、匹配模型曲线的小请求；达到 5 次时，从第 5 次开始仅对这类小请求取消倍率上限，目标变为 `max(B, min(F, W))`，允许达到上千倍，实际数值仍由曲线决定。窗口内计数降至阈值以下后自动恢复普通倍率，大请求始终使用普通倍率。`request_threshold` 可设为 1 至 10，`max_input_tokens` 可调整；二者及开关均支持 Key 部分覆盖。

一次客户端请求的内部重试及重复汇总共用一次观察决定，失败尝试和未完整完成的上游流不增加计数。流式在上游成功结束、准备最终 Usage 时计数，之后客户端若断开，不回滚已完成的上游观察。当前单 core 运行时内存按 Key 维护计数，保留最近 10 个时间点，通过现有 GC wheel 回收闲置窗口；重启清空，多个独立 core 不共享窗口。修改小请求 Token 上限使用新的观察窗口。

例如原有策略给出 40,000 输入（其中 70% 为缓存），曲线参考为 200,000，默认倍率最多提高到 120,000（缓存 84,000，非缓存 36,000）。参考值若只有 45,000，则只提高到 45,000；不是所有请求固定乘 3。

流式最终 `message_delta.usage`、非流式 `usage`、Usage 日志及网关计费共用汇总函数。原始上游计数仍保留在 `kiro_runtime_token_usage`；触发保底的请求增加 `kiro_credit_input_floor`，包含参考说明、积分、查表值、配置倍率、倍率允许的最大输入、是否触及或绕过倍率上限、最终目标、调整前后缓存/非缓存输入。小请求另记录 `kiro_small_request_burst`（300 秒窗口、输入上限、触发数、最近小请求数、是否触发），其中最近请求数封顶为 10，10 表示至少 10 次。控制台 Usage 显示积分保底、倍率封顶或高频小请求不限倍率标识。

每条请求的缓存比例保持原值；由于不同请求增长幅度不同，整日按 Token 加权的缓存命中率可能变化。这个下限策略也不会强行复刻昨天的请求分布，或保证每日额度与积分同比相同。

重新校准（导出文件和结果保存在仓库外）：

```sh
python3 scripts/calibrate_kiro_input_floor.py /tmp/usage-export.json \
  --key-name YOUR_KEY_NAME --reference 'YYYY-MM-DD UTC+8; input P50' \
  --output /tmp/input-floor-policy.json --report /tmp/input-floor-report.json
```

脚本使用既有审计导出的根记录及有序 `attempts`，仅读取本地文件。审阅样本和曲线后，将输出作为 `credit_input_floor` 保存。关闭单 Key 保底的部分覆盖为 `{"credit_input_floor":{"enabled":false}}`；其他覆盖字段仍可照常并存。

单 Key 调整倍率的部分覆盖为 `{"credit_input_floor":{"max_input_growth_multiplier":1.25}}`，不改变模型曲线及原缓存策略。校准脚本的 `--max-input-growth-multiplier` 参数默认 3，重新校准时可显式指定当前所需倍率。

单 Key 将小请求触发数改为 3 的部分覆盖为 `{"credit_input_floor":{"small_request_burst":{"request_threshold":3}}}`。要保留普通保底而禁用小请求例外，将其中的 `enabled` 设为 `false`。

`credit_input_floor_replay` example 可离线调用实际 Rust 保底函数，输入是匿名样本数组（`model`、`credit_usage`、`credit_usage_missing`、`input_uncached_tokens`、`input_cached_tokens`，以及可选的 `small_request_burst` 观察结果），输出逐行调整结果及倍率封顶/豁免状态；文件路径后的可选参数可指定倍率。该工具不自行维护时间窗口，历史窗口须按请求完成时间、Key 和成功口径预计算。HTTP 回归用例覆盖连续 6 次流式/非流式请求、开关、不同倍率、触发边界、Key 命中率与原始上游计数保留。
