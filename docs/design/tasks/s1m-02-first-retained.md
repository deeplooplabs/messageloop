# S1M-02 规格 — 发布去 first_retained

| 字段 | 值 |
| --- | --- |
| 状态 | 实施（2026-12-26 派发） |
| 设计依据 | [百万并发集群设计](../2026-12-26-million-connection-cluster.md) §3.4「发布」、§2.1 #8 |
| 列车 | R1 速赢 |

## 1. 问题

每次持久化发布后同步执行 best-effort 的 `updateFirstRetained`（`XINFO STREAM` + `SET`）：`pkg/redisbroker/redis.go:561`（调用）与 `:565-594`（实现）。发布路径因此是 3 个 Redis 往返（设计 §2.1 #8），单分片发布吞吐被压到估算 1–2 万/s。

## 2. 目标

发布只剩 1 个往返（publish Lua 脚本，内含 INCR + XADD + 2×PEXPIRE + PUBLISH——P0-2 原子性不动）。`first_retained` 标记键机制整个删除；`History` 的 `FirstRetained` 一律取本批第一条（今天标记缺失时的回退路径 `history.go:83-85`，成为唯一路径）。

## 3. 语义论证（不变性）

- 标记的值 = 每次发布后流内最老 entry 的 offset ≈ 全范围读路径下的本批第一条；`HistoryPage` 的 `HistoryGapHeadTrimmed` 判据（`firstRetained > sinceOffset`）在两者之下一致。
- 差异只在"部分范围读且更老 entry 已被裁剪"的窗口；该窗口今天也依赖 best-effort 标记，语义至多从"best-effort 更准"变为"本批第一条"，方向仍是保守（多报 gap 不会丢消息，恢复会重复——at-least-once 允许）。

## 4. 改动清单

| 文件 | 改动 |
| --- | --- |
| `pkg/redisbroker/redis.go` | 删 `updateFirstRetained`（约 565–594）与 publish 内调用（约 561）；删 retainedKey 相关 |
| `pkg/redisbroker/history.go` | 删标记 GET（约 74–86 的 marker 读取与分支）；`FirstRetained` = 本批第一条 offset（无条目则 0）；注释改写为唯一路径 |
| `pkg/redisbroker/*_test.go` | 全包 grep `retained` 更新断言；新增用例：流被 `MAXLEN` 裁剪后 `History` 按本批第一条报 `HistoryGapHeadTrimmed` |
| `docs/`（如引用实现） | grep `first_retained`；有实现描述处同步 |

## 5. 测试与验收

- `MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./pkg/redisbroker/... -race`（本机 127.0.0.1:6379 已有 redis:7-alpine 容器）。
- 代码检查：publish 路径只剩 `publishScript.Run` / `fencedPublishScript.Run` 一次调用；无 XINFO、无标记 SET。
- 全仓 `grep -rn retained pkg/ internal/` 无实现残留（测试与文档按 §4 更新后）。
- P0-2 的发布原子性既有测试全部保持绿。

## 6. 非目标

- 不动 publish / fencedPublish Lua 脚本本身。
- 不动键前缀（前缀更名是 S1M-09；本 PR 时代码仍写 `ml2:` 常量）。
- 不做发布侧流水线 / group commit（设计 §8 明确不做）。