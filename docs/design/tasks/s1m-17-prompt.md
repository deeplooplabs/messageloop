# S1M-17 第三方实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

依赖：S1M-13（三值模型/offsets HASH，`792ff8e`）、16（投递 worker 16 个按频道哈希，`56b9214`）、**S1M-14（admission/resume 限流——你的树必须以 14 落地后的 main 为基；14 未落地不派发，行号 grep 重锚）**。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录（工作目录）：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **S1M-17（非阻塞扇出、writer 回填（含 B1 §7.2）、O(1) 攒批阈值）**。唯一规格书（必须先通读再改代码）：

docs/design/tasks/s1m-17-nonblocking-fanout.md

背景设计（只读）：
- docs/design/2026-12-26-million-connection-cluster.md §3.4（341-346、350）、§7:621（M4 门禁）
- docs/design/delivery-offset-semantics.md §5.3/§5.4（现状审查）、§7.2/§7.3/§7.4、§8（测试矩阵）

## 动手前先读

- `internal/session/hub.go`（`BroadcastPublications` :425-666 全流程：编组共享 :538-590、`sendOne` :601-618、串行/波次 :620-654、`recordDeliveredOffsets` :720-756；`broadcastWriteBudget` :34-43、`broadcastParallelLimit` :27、threshold :522；`NumSubscribers` :405 vs `NumMatchingSubscribers`/`mergeMatchingSubscribers` :813-835；`wcSubs` :85-86）
- `internal/session/session.go`（`queuedFrame` :217-225、`sendQueue` 双 lane + `tryEnqueue` :230-307、`writerLoop`/`writeFrame`/`handleWriteError` :761-813、`enqueue`/`enqueueBytes` :847-938（`ErrSendQueueFull`→`Close(3512)` :914-922、`select frame.done` :927-932、非 Attached 落尾直写 :934-937）、`broadcastEnqueueHookForTest` :68-79）
- `internal/session/client.go`（`sendFrame` :175-187——非阻塞入口的改造对象；**顺手清理 :1884 过时的 "member keys (TTL 60s)" 注释**——12 号显式成员模型下已失效）
- `internal/runtime/session_runtime.go`（:215 runtime 侧 `broadcastParallelLimit`——presence/gap 扇出用，本 PR 删）
- `internal/runtime/node.go`（`fanOutToRecipients` :1797-1832、`presenceGapWriteBudget` :1783-1788、`onGap` :1861-1900 + `gapSlots`、`sendGapNotice` :1905-1936）
- `internal/runtime/recover.go`（res 三值字段 :73-79、replay 循环 :291-310、safeCheckpoint 选择 :327-342、`finishRecovery` :560-655、`resumeCheckpoint` :442-455 + 消费点 :409——seed 与回放显式合并的挂点）
- `internal/runtime/broadcast_batcher.go`（`subCount` 缝 :82、`Deliver` 阈值分支 :114、`fanoutMu`/`immediateOrdered` 排序契约 :281-543）
- 上述文件的既有测试：`internal/session/hub_test.go`（:520 SlowWriter、:1144 LargeFanOut、:1065-1128 Dedup 族、:584/:662 编组族、:467/:936 广播族）、`hub_batch_test.go`、`internal/session/session_test.go`（lane-full :230/:274）、`internal/runtime/broadcast_batcher_test.go`、`internal/runtime/cluster_offsets_test.go`（:20/:58/:85）

## 硬性约束

- 只改规格 §2-§4 范围的文件与其测试：`internal/session/{hub,session,client}.go` + 上述测试、`internal/runtime/{session_runtime,node,recover,broadcast_batcher}.go` + 测试。`go.mod` 不动、proto 不动、`internal/wire` 不动（本 PR 无 wire 面）。**14 刚落的面（admission/resume 限流/快速失败/命令总线超时）零改动**。
- 编组面不动（按编码一次编组共享字节）；阻塞写结果路径（`Send`/`enqueue`/`enqueueBytes` 的调用方：PublishAck、RPC reply、recover 回放）不动。
- **回放帧不携带回填字段**（规格 §3 关键不变式）；回放检查点 = 显式一次 `MergeMaxWrittenOffset(safeCheckpoint)`（与 `RecoverComplete.position` 同值）。
- 次序不变式：同会话同频道顺序 = 入队顺序；batcher 批间排序契约零变化（`broadcast_batcher_test.go` 全量复跑通过为证）。
- O(1) 判定必须动态（通配订阅随时增删）；有任一通配时保持 `NumMatchingSubscribers`。
- 不要 `git commit` / `git push`；改动留在工作树。工作树里如有别人的在途改动照「不还原、不修改、不提交」处理。
- gofmt 你改动的文件。
- 测试命令（Redis 已在 127.0.0.1:6379；**DB 号 0-15 已全占（14 取走 0-2）——新 Redis 集成测试不取新号，同包顺序复用**：internal/runtime 的测试复用该包独占号（如 8 death-cleanup / 14 cluster-atomic——同包顺序执行 + 每测 FlushDB + 无 t.Parallel，无干扰），报告取号与复用理由；绝不取 pkg/redisbroker / cmd 侧的号（跨包并行））：

  MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/session/... ./internal/runtime/... ./pkg/redisbroker/... ./internal/config/... ./cmd/server/... -count=1

  加 `go build ./...` 全绿 + `golangci-lint run` 0 issues + **`-race` 复跑**（`go test ./pkg/redisbroker/ ./internal/runtime/ ./internal/session/ -race -count=1`——主 agent 的验收电池门禁）+ 基线复跑（`go test ./pkg/redisbroker/ -run '^$' -bench BenchmarkRedisBrokerPublish -benchtime=100x`、`go test ./internal/runtime/ -run '^$' -bench BenchmarkResumeRemote -benchtime=5x`——须 MESSAGELOOP_TEST_REDIS_REQUIRED=1；非阻塞化后投递路径基准不得回退）。

## 完成报告（必须交回，中文）

1. 改动文件清单（含新增）
2. 测试命令与输出尾行（原文粘贴；含 -race 复跑与基线输出行）
3. 与规格的任何偏差及理由（尤其：非阻塞入口的最终形态与 Authenticating 落尾直写分支的去留；`queuedFrame` 回填字段的形态；writerLoop 的合并挂点；回放显式合并的落点（`finishRecovery` 还是别处）；seed 的确切挂点（`resumeCheckpoint` 消费循环哪一行）；`MessagesDelivered`/`DeliveryFailures` 的计数时机；`gapSlots` 包装的去留与理由；O(1) 判定的形态（Hub 方法 vs 构造时闭包）；既有测试的等价转移清单（逐条）；新测试 DB 取号；runtime 侧 `broadcastParallelLimit` 的最终命运；删除项 grep 全仓残留自证）
````

---

主 agent 验收提示（不随 PR 派发）：

- 非阻塞性：慢 writer 下 `BroadcastPublications` 立即返回；presence/gap 同入口不再占投递 worker；`broadcastWriteBudget`/`presenceGapWriteBudget`/两侧 `broadcastParallelLimit`/`broadcastParallelThreshold`/`recordDeliveredOffsets` grep 全仓无残留。
- 回填：B1 §8.1 全行落地（批最大/写失败/detach 不回填/detach-then-later/transient/wildcard）；回放帧零回填字段（B1 §8.3 "Replay gap partial"——Hub 不越洞）；`MergeMaxWrittenOffset` 四 no-op 语义（offset 0/wildcard/订阅移除不创建/max-guard）。
- 采纳与回放合并：B1 §8.3 的 Snapshot adoption / Next takeover after replay / Replay updates hub 三行集成测试过。
- O(1)：无通配 → `NumSubscribers` 恒等断言 + 动态切换测试；有通配路径不变。
- 次序：`broadcast_batcher_test.go` 全量复跑零变化；同会话 FIFO；oversize 不越批。
- 电池：五树套件 + **`-race` 三包** + 基线（投递基准不回退）。
- 14 的面零改动；proto/wire 零改动；client.go:1884 过时注释已清。