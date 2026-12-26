# S1M-04 规格 — Hub 会话索引分片、idle tick、入站 context、DrainAll 池、启动预检

| 字段 | 值 |
| --- | --- |
| 状态 | 实施（2026-12-26 派发） |
| 设计依据 | [百万并发集群设计](../2026-12-26-million-connection-cluster.md) §3.5「连接面」、§2.1 #12/#13/#17 |
| 依赖 | S1M-03（`session.go` 串行前序，已落工作树） |
| 列车 | R1 速赢（不改协议、不改节点协作，可滚动上线） |

## 1. 问题

- Hub 会话索引 `sessions map[string]*Session` 用 hub 全局 `h.mu`（`internal/session/hub.go:64-66`）：每个 Add / Remove / resume 查找都串行在一把锁上（§2.1 #12）。
- idle 检测周期 = `idle_timeout`，实际检测窗口 1–2 倍（默认 300–600 s，§2.1 #13）。
- 每条入站消息分配 `WithCancelCause` + `AfterFunc` + `WithValue`（`internal/session/operation.go:56-96`，§2.1 #17）。
- `DrainAll`（hub.go:936-953）每会话一个 goroutine，无界。
- 启动无 `RLIMIT_NOFILE` 预检、无连接上限键。

## 2. a) Hub 会话索引分片

- `sessions` 按 `fnv1a(sessionID) % 64` 分 64 片，每片独立 `RWMutex`（新增分片结构；`connShards`/`subShards` 不动）。
- 锁序固定为 **会话索引片 → connShard**：`Add` / `RemoveSessionIfMatches` 在"索引片锁 + connShard 锁"内完成注册与索引更新；`LookupSession` 只拿索引片读锁——索引命中的会话必然已注册完成，可见性与今天全局锁下一致（设计 §3.5 的论证）。
- `PrepareSessionUser`（hub.go:999-1054）按新锁序改写并保持原子迁移语义。
- 遍历路径（`Sessions()`、`DrainAll`、`GetActiveChannels`）按分片聚合。
- `h.mu` 若仅剩会话索引用途则删除；若另有用途则保留并写明，报告中说明裁决。

## 3. b) idle 检测周期

- `internal/session/heartbeat.go` 的 idleTicker 周期 = `IdleTimeout / 4`，下限 250 ms（秒级心跳配置下的防御；`0` 禁用语义不变）。
- 实际检测窗口 ≤ 1.25 × `idle_timeout`；该语义变化已记设计 §10 #9，默认 `idle_timeout` 不变。

## 4. c) 入站操作 context

- `beginOperation`（`internal/session/operation.go:56-96`）：同步短操作（subscribe/publish/ping 等读循环内处理）不再 per-message 分配 `WithCancelCause` + `AfterFunc` + `WithValue`——直接复用会话 `opCtx`；fence 检查（`context.Cause` / leaseVersion 检查）语义不变。
- RPC 与异步操作（survey 等）仍按各自路径派生子 ctx（清理/取消语义保留）。
- 门禁：既有 operation/fence 相关测试**不改动且全绿**；`operationScope` 的 `leaseVersion` 仍可用于 fence 判定。

## 5. d) DrainAll 有界池

- hub.go:936-953：`DrainAll` 用 256 worker 的池（channel + WaitGroup）取代每会话一个 goroutine；语义不变（全部会话收到 disconnect 并等待关闭）。

## 6. e) 启动预检 + `server.limits.max_connections`

- `internal/config/config.go`：`server.limits.max_connections`（默认 0 = 不限）——**键在本 PR 落地**，执法（连接期拒绝）是 S1M-14；解析 + 校验（≥ 0）+ `cmd/server/envconfig.go` 允许清单。
- `cmd/server`（main.go 或 runtime.go）：启动时 `syscall.Getrlimit(RLIMIT_NOFILE)`；配置了 `max_connections` 且 soft < `max_connections + 1024` 时先把 soft 提到 hard（`Setrlimit`），仍不足 → 拒绝启动并给出明确错误；始终打印生效的 fd 限制与 `GOMEMLIMIT` 设置建议（日志一行）。

## 7. 测试与验收

- hub：并发 Add/Remove/LookupSession（多 goroutine + `-race`）无死锁（锁序验证）；既有 hub 测试全绿（引用内部结构的测试按最小适配）。既有可见性语义：`Add` 后 `LookupSession` 立即可见（回归用例）。
- heartbeat：tick = `IdleTimeout/4`、窗口 ≤ 1.25×；0 禁用不变。
- operation：per-message 分配消除（`testing.AllocsPerRun` 断言或等价基准）；既有测试全绿。
- DrainAll：池化后全部会话关闭的语义断言。
- config/env：新键用例（0 默认、env 覆盖、负值拒绝）；fd 预检（软提硬、不足拒启、打印）的可测提取。
- 命令：`MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/session/... ./internal/config/... ./cmd/server/... -race`。

## 8. 非目标

- 非阻塞扇出与 writer 回填（S1M-17）；O(1) 阈值检查（S1M-17）；`idle_timeout` 默认值变更（不变）；准入执法（S1M-14）；其余新键（S1M-09 起）。