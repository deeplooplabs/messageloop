# S1M-01 规格 — SDK 重连全抖动

| 字段 | 值 |
| --- | --- |
| 状态 | 实施（2026-12-26 派发） |
| 设计依据 | [百万并发集群设计](../2026-12-26-million-connection-cluster.md) §3.3「SDK」、§2.1 #4 |
| 列车 | R1 速赢（不改协议、不改节点协作，可滚动上线） |

## 1. 问题

两个 SDK 的重连退避都是固定指数、无抖动：

- Go（`sdks/go/client.go` 的 reconnectLoop，delay 增长约 2374–2377）：`delay = delay × factor`，封顶 max。
- TS（`sdks/ts/src/client/client.ts` 约 955）：`Math.min(initial × multiplier^attempts, max)`。

节点故障恢复或滚动发布时，数万客户端以同一节奏重连——同步风暴（设计 §2.1 #4）。

## 2. 目标语义

每次尝试的重连延迟（n 从 0 计）：

```
delay = random(0, min(max, initial × factor^n))
```

- 每次尝试独立取样；上界仍是 `min(max, initial × factor^n)`；均值 ≈ 上界的一半。
- `MaxAttempts`（0 = 无限）、重连入口流程、`AutoReconnect` 默认值（Go `false` / TS `true`）全部不变——默认值属部署文档事项（S1M-20），本 PR 不动。
- 随机源：Go `math/rand/v2` 的 `rand.Float64()`；TS `Math.random()`。
- 计算必须可测：提取为纯函数，注入 `[0,1)` 抽样值。

## 3. 改动清单

| 文件 | 改动 |
| --- | --- |
| `sdks/go/client.go` | reconnectLoop 的 delay 计算改全抖动；建议纯函数 `jitteredDelay(initial time.Duration, factor float64, attempts int, max time.Duration, r float64) time.Duration`（同文件或新文件） |
| `sdks/ts/src/client/client.ts` | 同构 `jitteredDelay(initialMs: number, multiplier: number, attempts: number, maxMs: number, r: number): number` |
| 两 SDK 各自测试 | 纯函数单测 |

## 4. 测试与验收

- 纯函数：`r=0 → 0`；`r→1⁻ → 上界`；attempts 增大时上界收敛到 `max`；0 初始延迟等非法参数的防御行为。
- 分布（固定种子、非 flaky）：抽样 2000 次，均值落在上界的 `[0.4, 0.6]` 倍以内。
- 命令：`go test ./sdks/go/...`；`sdks/ts` 跑既有测试脚本（无则 `npm run build` 通过并注明）。
- 服务端零改动：`git status` 不应出现 `sdks/` 之外的新改动。

## 5. 非目标

- `retry_after` 遵循、`Redirect` 处理、`cell_id` 回带——全部是 S1M-06。
- 不改协议；不改任何默认值；不做指数底数变更。