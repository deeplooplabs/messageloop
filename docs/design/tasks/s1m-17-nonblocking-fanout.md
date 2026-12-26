# S1M-17 规格 — 非阻塞扇出、writer 回填（含 B1 §7.2）、O(1) 攒批阈值

| 字段 | 值 |
| --- | --- |
| 状态 | 待实施（规格完成；**派发须在 S1M-14 验收落地后**——internal/session 与 internal/runtime 文件面全重叠，严格串行。行号基于 `77ce9f7`，14 落地后 grep 重锚） |
| 设计依据 | [百万并发集群设计](../2026-12-26-million-connection-cluster.md) §3.4 扇出（343-346：非阻塞入队/writer 回填/阻塞路径保留/presence 与 GapNotice 统一入口）、§3.4:350（O(1) 攒批阈值检查）、§2.1:120（热路径行 #17）、:514（PR 表：非阻塞扇出与 writer 回填（含 B1 §7.2）、O(1) 阈值，R2）、:551（22 依赖本 PR 的统一非阻塞入口）、:711（集成风险表：detach 在队帧不回填——复用 B1 §8 矩阵）、§7:621（M4 门禁：投递 p99 降一个数量级的机制面）；[delivery-offset-semantics.md](../delivery-offset-semantics.md) §5.3/§5.4（现状审查）、§7.2（`MergeMaxWrittenOffset` 入口——17 落地）、§7.3（三值模型——13 已落回显、17 落 Hub 合并）、§7.4（不新增状态）、§8（测试矩阵——本 PR 的回填时序与恢复检查点行） |
| 依赖 | S1M-13（`792ff8e`：三值模型/`RecoverComplete.position` 语义、offsets HASH H 值、`resumeCheckpoint` max(S,H,C) `recover.go:442`）；S1M-16（`56b9214`：投递 worker 16 个按频道哈希——扇出阻塞直接拖住同 worker 上所有频道，本 PR 是其解绑）；S1M-04/10/11（registry 与 fanout 周边面稳定）；**同包串行：S1M-14（`77ce9f7` 派发中——client.go/recover.go/node.go/cluster_resume.go 行号会漂移）** |
| 列车 | R2（1.2 人周；文件面：`internal/session/{hub,session,client}.go` + `internal/runtime/{session_runtime,node,recover,broadcast_batcher}.go` + 各自测试——与 14 的文件面全重叠，**只能串行**） |

## 1. 问题（行号 = `77ce9f7`，14 落地后重锚）

- **扇出阻塞在写确认上**：`BroadcastPublications`（`hub.go:425`）逐订阅者 `sendOne`（:601-618）→ `client.sendFrame`（`client.go:175-187`）→ `enqueueBytes` 的 `select frame.done`（`session.go:927-932`）等 writer 写完才返回——整批 fanout 在 `broadcastWriteBudget` 10 s ctx（`hub.go:34-43`）下逐订阅者等待；>8 订阅者再套 64 并发信号量波次（`broadcastParallelLimit` `hub.go:27`、`broadcastParallelThreshold` :522、串行/波次分支 :620-654）。投递 worker（16 个按频道哈希，16 号落）被单个慢消费者拖满预算，同 worker 的其他频道全部连带。
- **presence/GapNotice 扇出同构阻塞**：`fanOutToRecipients`（`node.go:1797-1832`）与 `sendGapNotice`（:1905-1936）用 `Client.Send`（阻塞等写确认）+ `presenceGapWriteBudget` 10 s（:1783-1788）+ runtime 侧同名 `broadcastParallelLimit`（`session_runtime.go:215`）；`onGap`（:1861-1900）还因 Send 阻塞而需要 `gapSlots` 后台 goroutine 包装，避免阻塞 catch-up 消费者。
- **回放与采纳不落 Hub 检查点**：`recoverSubscription` 只更新 `res.lastWritten`（`recover.go:291-310`），`finishRecovery` 只回显 `RecoverComplete.position`（:560-655）——`Subscriber.DeliveredOffset` 不动。B1 §5.4 缺口 1 未修：§7.2 的两个用途（2 回放合并、1 新 Owner 采纳）均未落，§8.3 的 "Replay updates hub"、"Next takeover after replay"、"Snapshot adoption" 三行没有实现。
- **攒批阈值检查 O(S)**：`newPublicationBatcher.subCount = node.hub.NumMatchingSubscribers`（`broadcast_batcher.go:82`）在 `Deliver`（:114）里每条持久消息跑一次——`mergeMatchingSubscribers`（`hub.go:813-835`）= exact map 全量 + matcher lookup。Hub 无任何通配订阅时 `NumSubscribers`（:405，O(1)）与之恒等（无 pattern 可覆盖 ch）。

## 2. 非阻塞扇出（§3.4:343）

**`BroadcastPublications` 改造**（`hub.go:425-666`；编组面不动——按编码一次编组共享字节 :538-590）：

- per-subscriber 改为**非阻塞入队**：新增 Session 侧非阻塞入口（形态 agent 定，报告说明），语义 = max-size 检查（`ErrOutboundTooLarge`）+ marshaler 一致性检查（`errMarshalerChanged` 的重编组等价——不得送错编码）+ `tryEnqueue` + **成功即返回（不等 `frame.done`）**。
- 删除（grep 全仓无残留为证）：`broadcastWriteBudget`（`hub.go:34-43`）、`broadcastParallelLimit`（`hub.go:27` 与 `session_runtime.go:215` 两处）、`broadcastParallelThreshold`（:522）与串行/波次分支（:620-654）、`recordDeliveredOffsets`（:661-663 调用 + :720-756 定义——max-guard 逻辑转移到 §3 的 `MergeMaxWrittenOffset`）、`presenceGapWriteBudget`（`node.go:1783-1788`）。
- **队列满 → `Close(3512)` 保持既有策略**（`enqueueBytes` :914-922 的行为在非阻塞入口里不变）；marshal 错误照旧 log + `DeliveryFailures`、不 Close（今天也不 Close）。
- `broadcastEnqueueHookForTest`（`session.go:68-79`）保持「入队被接受后」触发（随等待消失的只是写确认等待）。
- Authenticating 前置直写分支（`enqueueBytes` :934-937 的落尾直写）在非阻塞入口里的去留由 agent 裁定（fanout 目标应均为 Attached/Detached——若证明不可达可去掉，报告说明）。
- **阻塞路径不动**（§3.4:345）：需要写结果的 `Send`/`enqueue`/`enqueueBytes`（PublishAck、RPC reply、recover 回放）原样保留，`Send` 调用方的 ctx 语义不变。

**presence/GapNotice 统一入口**（§3.4:346）：

- `fanOutToRecipients`/`sendGapNotice` 改走同一非阻塞入口（帧为 transient/信号帧——回填字段零值，见 §3）；入队失败照旧 warn + `PresenceFailures`/`DeliveryFailures`。
- `onGap` 的 `gapSlots` 后台包装去留由 agent 依「不得阻塞 catch-up 消费者」不变式裁定并报告（非阻塞入口本身已不阻塞；但入队路径上的 `Close(3512)` 调用仍可能做实际清理工作——保留则说明理由）。

**次序不变式（必须保持，既有测试复跑为证）**：同会话同频道数据帧顺序 = 入队顺序（单队列 FIFO——今天的排序从来不依赖写确认）；`fanoutMu`/`immediateOrdered` 的批间排序契约（`broadcast_batcher.go:281-543`）不变；oversize immediate 不越批、flush 批内 offset 序——`broadcast_batcher_test.go` 既有用例全量复跑通过。

## 3. writer 回填与 `MergeMaxWrittenOffset`（§3.4:344 + B1 §7.2/§7.3）

- **新 `Hub.MergeMaxWrittenOffset(ch string, session *Session, offset uint64)`**（B1 §7.2 全语义）：只处理 exact channel、`offset > 0`；查 `(channel, session)` 当前订阅；subShard 锁内 max-guard；不发送、不影响通配、**不创建订阅**（订阅已移除 → no-op）。
- **`queuedFrame`（`session.go:217-225`）加回填字段** `(channel, maxOffset)`（形态 agent 定；零值 = 不回填——阻塞路径与 transient 帧不带）；`writerLoop`（:761-774）在 `writeFrame` 返回 nil 且 `maxOffset > 0` 时调 `rt.Hub().MergeMaxWrittenOffset`（`rt == nil` 的裸测试会话跳过）。批共享一帧 → 批最大一次合并（B1 §8.1 "Batch max written"）。
- **detach 语义不变**（设计 :711 风险行）：`queue.close`（`session.go:293-307`）使在队帧失败、writer 不写 → 不回填——「detach 时在队的帧不回填」与今天一致；写失败的帧同样不回填（`writeFrame` err ≠ nil → `handleWriteError`）。
- **回放不按帧回填（关键不变式）**：回放帧（`recoverSubscription` 的逐条 `Send`）**不携带回填字段**——否则 gap 场景逐帧合并会以 `lastWritten` 越过未证连续的洞，破坏 B1 §7.3 的 safeCheckpoint=preReplay 规则（§8.3 "Replay gap partial" 断言其不发生）。回放检查点的合并是**显式一次**：收尾点（`finishRecovery` 或等价处，agent 定并报告）在 `res.OffsetSet` 时 `MergeMaxWrittenOffset(res.Channel, c, res.Offset)`（与 `RecoverComplete.position` 同值）。
- **新 Owner 采纳 seed**（B1 §7.2 用途 1）：resume 恢复路径里每个从快照恢复的 exact channel，本地注册后 `MergeMaxWrittenOffset(ch, session, 采用的检查点)`——检查点 = `resumeCheckpoint`（`recover.go:442-455`，max(S,H,C)）在消费点（:409 附近）的值，**仅 found 时 seed**。B1 §8.3 的 "Snapshot adoption"（resume 后无 live/replay 写入 → 新 Hub 已含采纳值）/"Next takeover after replay" 落测试。
- `Subscriber.DeliveredOffset` 字段名与 B1 §7.1 注释不动（「Max CONFIRMED TRANSPORT WRITE」语义在回填后精确成立）；`ClusterSessionSnapshot.ChannelOffsets` 的 JSON key `channel_offsets` 不动（B1 §7.1 兼容行）。
- Metrics 计数时机（`MessagesDelivered`/`DeliveryFailures` 计在入队成功还是写完成）由 agent 定并报告；不变式：失败仍计数、成功计数不虚增。

## 4. O(1) 攒批阈值（§3.4:350）

- `subCount` 缝（`broadcast_batcher.go:82`、`Deliver:114`）：**Hub 无任何通配订阅**（wcSubs 空，`hub.go:85-86`）→ 用 `NumSubscribers`（:405，O(1)——无 pattern 可覆盖 ch，与 matching 恒等）；**有任一通配订阅** → 保持 `NumMatchingSubscribers`（:833）。判定必须**动态**（通配订阅随时增删——加删后路径切换有测试）。形态（Hub 新方法 vs batcher 构造时闭包判断）agent 定，报告说明。
- `BatchingSettings.MinSubscribers` 与其余攒批设置不动；survey 闸门 / presence 快照 cap 的计数路径不动（非目标）。

## 5. 测试与验收

- **单元（session/hub，纯内存）**：
  - `MergeMaxWrittenOffset` 语义（B1 §7.2）：offset 0 no-op；wildcard no-op；订阅已移除 no-op（不创建）；max-guard 不回退。
  - 回填时序（B1 §8.1 矩阵行，适配非阻塞形态）：Batch max written；Write failure（不推进 + writer 关闭 + 后续无新 offset）；Queue drop on detach；Detach then later write（新帧成功可越过失败旧帧——值非 contiguous 明示）；Transient excluded；Wildcard excluded（exact+wildcard 只收一次、只 exact 记 offset）；「Write timeout unknown」行随预算删除转移为「入队后写仍会发生、回填只在真写成功」。
  - 非阻塞性：慢 writer 下 `BroadcastPublications` 立即返回；lane 满 → 最终 3512（既有行为）；presence/gap 同入口不再占投递 worker。
  - O(1) 阈值：无通配 → `NumSubscribers` 路径（与 matching 计数恒等断言）；有通配 → matching 路径；动态切换（加/删通配订阅）。
  - 排序保持：>8 订阅者并入队后每会话同频道顺序不变（B1 §8.2 "Fanout parallel"/"Session writer FIFO"）；同会话 control 优先不重排 data 相对顺序。
- **回放与采纳（internal/runtime，Redis REQUIRED）**：B1 §8.3 行——Replay updates hub（快照 5、回放 6..10 无 gap → Hub 10、再次快照含 10）；Next takeover after replay；Replay partial send failure（checkpoint 6）；Replay gap partial（Hub checkpoint 不越洞）；Snapshot adoption（resume 后无 live/replay 写入 → 新 Hub 已含采纳值）。
- **适配面（agent 报告逐条列等价转移）**：`TestHub_BroadcastPublication_SlowWriterHitsBudget`（`hub_test.go:520`——预算删除后转「非阻塞返回 + offset 不动直到写完成」）；hub 广播族（:467/:584/:662/:936/:1065-1144）断言同步点转移到「transport 写记录完成后」；`hub_batch_test.go` 批最大记录时机转移（写完成后断言）；`cluster_offsets_test.go`（:20 live 推进用例）同步点转移；`broadcast_batcher_test.go` 全量复跑（排序/背压/Close 不变量零变化）；presence/gap 单测随 `presenceGapWriteBudget`/波次删除的适配。
- **门禁**：`MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/session/... ./internal/runtime/... ./pkg/redisbroker/... ./internal/config/... ./cmd/server/... -count=1`；`go build ./...`；gofmt；lint 0；**`-race` 三包复跑**（session+runtime+redisbroker——验收电池门禁）；基线复跑（`BenchmarkRedisBrokerPublish -benchtime=100x`、`BenchmarkResumeRemote -benchtime=5x`——非阻塞化后投递路径基准不回退）。
- **DB**：Redis 测试 DB 0-15 已全占（14 号取走 0-2：redisbroker takeover-timeout=0、runtime 快速失败=1、槽+预算联合=2）。新增 Redis 集成测试**不取新号——同包顺序复用**：Go 同包测试顺序执行、每测 FlushDB、无 t.Parallel——同包内无干扰；跨包同号才是既有事故源（DB 13 directory-batch vs takeover 家族）。本 PR 的 B1 §8.3 场景在 internal/runtime——复用该包独占号（如 8 death-cleanup 或 14 cluster-atomic——报告取号与复用理由）；绝不使用 pkg/redisbroker / cmd 侧占用的号。纯内存测试不取号。

## 6. 非目标

- presence 攒批四件套（22——依赖本 PR 的统一非阻塞入口）；攒批默认开启 / projection 脏集合批量刷新（18）。
- proto/协议面零改动（`MergeMaxWrittenOffset` 纯内部，无 wire 变化、无 ACK 新增——B1 §7.4）。
- wildcard per-channel offset（B1 §7.4 明确不新增——通配交付不记录、不恢复，本 PR 维持）。
- contiguous checkpoint / gap state / 周期性 reconciliation（B2/B3/B4——保守回退已表达安全语义）。
- survey 闸门 / presence 快照 cap / 大频道治理算术（policy 面——20/21）。
- `Send`/`enqueue`/`enqueueBytes` 的阻塞语义与其调用方（PublishAck/RPC/replay）不变；DrainAll/heartbeat/idle tick 不变。
- 命令总线连接模型（15）、鉴权缓存（15）、Cell/WRONG_CELL（19）。