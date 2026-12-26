# S1M-18 规格 — 攒批投递默认开启、projection 批量刷新

| 字段 | 值 |
| --- | --- |
| 状态 | 待实施（规格完成；**派发须在 S1M-17 验收落地后**——node.go/recover.go 文件面重叠，串行。行号基于 `44c512c`，17 落地后 grep 重锚） |
| 设计依据 | [百万并发集群设计](../2026-12-26-million-connection-cluster.md) §3.4:351（攒批投递默认开启，`server.broadcast.enabled: false` 关闭）、§3.4:353（projection 的逐订阅调整改为节点内脏集合，每 1 s pipeline 刷新一次；`GetChannels` 的计数最多滞后 1 s）、:515（PR 表：攒批默认开启、projection 批量刷新——0.3 人周、无依赖、R2）、§7:621（M4 门禁：投递 p99 较 M0 降一个数量级——攒批是 17 非阻塞扇出之后的机制腿）、§2.1:120（热路径行） |
| 依赖 | S1M-16（`56b9214`：live bus——攒批共享投递 worker）、S1M-17（非阻塞扇出 + O(1) 阈值——批投递路径的最后一块，4dd9902 规格在案）；修复器 `ReplaceNodeChannels` 对账网（既有，10-11 落） |
| 列车 | R2（0.3 人周；文件面：`internal/config` + `internal/runtime/{node,cluster_resume,cluster_state,cluster_repair}.go`（或新文件）+ `pkg/redisbroker/cluster_query_store.go` + `internal/cluster/contracts.go`（如走批量接口）+ `cmd/server/envconfig.go` + 测试——与 17 重叠串行） |

## 1. 问题（行号 = `44c512c`，17 落地后重锚）

- **攒批默认关**：batcher 只在 `server.broadcast` 配置块存在时构造（`node.go:243-258` 的 nil 块直接跳过）——16 号的攒批吞吐收益到不了缺省部署；M4 门禁（3 万订阅频道投递 p99）需要缺省即攒批。
- **projection 每订阅变更一个脚本 RT**：订阅 saga（`node.go:714/:719`）、退订 saga（:811/:816）、resume 恢复（`cluster_resume.go:390`）、fence（`session.go:549/:562` 经 Runtime 面）逐条调 `AdjustChannelSubscriptions`（`cluster_query_store.go:68`——Lua：HGET + 净增量 + 零删 + EXPIRE）——订阅风暴 = 每订阅每增删一次 Redis RT，直接吃 M2 门禁的 Redis 命令预算（§7:619 每节点每 30 s 命令数）。

## 2. 攒批投递默认开启（§3.4:351）

- `BatchingConfig` 新键 `enabled *bool`：**nil = 开（缺省）**，显式 `false` = 关（batcher 不构造、逐条路径）。`Resolve` 零值即默认（`DefaultBatchMaxDelay` 8 ms / `MaxMessages` / `MaxBatchBytes` / `MinSubscribers` / `IdleReap`——`config.go:411-450`），bounds 校验照旧。
- `NewNode` 构造门改造：`cfg == nil || cfg.Broadcast == nil` → 用默认 settings 构造 batcher；显式 `enabled: false` → batcher 为 nil。Resolve 失败照旧 warn + 禁用（不 fail 启动）。Run 投递接线（:350-351）与 Shutdown Close（:377-378）不动。channel policy 的 per-pattern `batching` 覆盖与 `MinSubscribers` 阈值语义不变。
- envconfig：`server.broadcast.enabled`；Validate：bounds 照旧（`enabled: false` 时其余键照常解析——作为关闭时的静态文档值不报错）。

## 3. projection 批量刷新（§3.4:353）

- **Node 级脏集合**（`map[ch]int64` 累计增量，载体与锁形态 agent 定，报告说明）+ 刷新循环：缺省 1 s，新键 `cluster.projection_flush_interval`（正 duration；**缺省 1 s；显式 0 = 禁用批量刷新、回退逐条**——测试/直连逃生口；0-applies-default 还是 0-disables 由 agent 依 14 号的键族惯例定并报告——cluster 族 int 键是「0 应用默认」，duration 键是「0 禁用」——本键是 duration：**0 = 禁用**）；envconfig + Validate（正 duration 或空/0）。
- 刷新 = 一次 TxPipeline：每**非零净增量**频道一个调用（净 0 跳过——无写、无 TTL 刷新）；TTL 沿用 `defaultClusterQueryProjectionTTL`（`cluster_state.go:20`，10 min 不变）。Shutdown 排空（有界——参照 `batchCloseWaitTimeout` / offset flush 形态）。
- 全部既有调用点改走脏集合：订阅/退订 saga（`node.go:714/:719/:811/:816`）、resume 恢复（`cluster_resume.go:390`）、fence（`session.go:549/:562` 的 Runtime 面）。批量化接口形态由 agent 定并报告（QueryStore 新批量方法（contracts.go + noop/内存/Redis 实现）vs 节点侧 pipeline 循环调用既有脚本——脚本本身不变、无 Lua 改动）。
- **与修复器全量替换的一致性（必须钉住）**：`repairProjections`（`cluster_repair.go:360-382`）每轮从 hub 快照 `ReplaceNodeChannels`（DEL + HSET 全量替换）——在途脏增量的应用与替换存在**双重应用/丢失**两个交错（hub-订阅与脏增量是两步非原子；替换只看 hub）。要求：替换侧吸收（清除）其快照已包含的在途增量——协议形态（锁序——注意 subShard→projectionMu 的 ABBA 风险——与窗口界定）由 agent 设计并报告；**最低验收不变式：下一轮 `ReplaceNodeChannels` 后投影收敛于 hub 真值；瞬态偏差有界**。修复节奏与键布局不动（对账网原样）。
- `GetChannels`（Server API → `ListChannels`）计数滞后 ≤ 刷新间隔（缺省 1 s）——断言测试。

## 4. 测试与验收

- 单元：缺省构造（无 `server.broadcast` → batcher 非 nil 且默认 settings）；显式 `enabled: false` → nil batcher（逐条路径）；enabled 键解析 + env；0 语义。
- 脏集合：净 0 跳过（无 Redis 写断言）；1 s 批量刷新（注入短 interval 的受控断言）；TTL 刷新随 flush；Shutdown 排空；GetChannels 滞后 ≤ interval。
- 一致性：订阅/退订/修复器轮并发锤击 → 下一轮替换后收敛于 hub 真值（集成或紧内存形态，agent 定）。
- 适配面：`broadcast_batcher_test.go` 全量复跑（默认构造下不变量零变化）；既有 projection/repairer 用例复跑。
- 门禁：`MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/session/... ./internal/runtime/... ./pkg/redisbroker/... ./internal/config/... ./cmd/server/... -count=1`；`go build ./...`；gofmt；lint 0；**`-race` 三包**（session+runtime+redisbroker——验收电池门禁）；基线复跑（`BenchmarkRedisBrokerPublish -benchtime=100x`、`BenchmarkResumeRemote -benchtime=5x`——不回退）。
- **DB**：不取新号——同包顺序复用规则（见 [S1M-17 规格](s1m-17-nonblocking-fanout.md) §5 DB 节：0-15 全占，同包独占号复用，报告取号与理由）。

## 5. 非目标

- presence 攒批（22）；`lastApplied` 会话级（03 已落）；非阻塞扇出/writer 回填/O(1) 阈值（17）。
- projection 键布局 / TTL 值 / 修复器节奏 / 收割逻辑变化（`ReplaceNodeChannels` 对账网原样）。
- 跨节点投影合并或中心化计数（owner-projection 模型不变）。
- 协议 / SDK / wire 零改动；`internal/session` 的 sendQueue/writer 回填面不动。