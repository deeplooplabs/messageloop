# S1M-22 第三方实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

依赖：S1M-05（`OutboundMessage_PresenceBatch` 字段 21 已在 proto——零 proto 改动）、06、17（presence 扇出的非阻塞入口 `SendAsync`）、18（batcher 家族先例——镜像对象）、**S1M-15（排空/应答/缓存——你的树必须以 15 落地后的 main 为基；15 未落地不派发，行号 grep 重锚）**。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录（工作目录）：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **S1M-22（presence 可选攒批：服务端 batcher + 两个 SDK 的 presence_batch 解析）**。唯一规格书（必须先通读再改代码）：

docs/design/tasks/s1m-22-presence-batching.md

背景设计（只读）：docs/design/2026-12-26-million-connection-cluster.md §3.4:354、:361/:363（压力算术）、:367/:374-376（policy 治理）、:440/:458（配置与指标）、:551（依赖）。

## 动手前先读

- `internal/runtime/node.go`（`deliverPresenceEvent` ~:1955-2003——事件构造与 `fanOutToRecipients` 调用（17 号后非阻塞 `SendAsync` 循环）——accumulator 的接入点在其之前；`PresenceRecipients`（hub 侧带 ephemeral 标志的快照）；注意 node.go 已被 14（准入）/17（扇出）/18（攒批默认/投影脏集合）多轮改动，先 grep 重锚）
- `internal/runtime/broadcast_batcher.go`（**四件套镜像对象**：`channelAccumulator` 的双态 timer/上限/阻塞反压/IdleReap/Close 扫尾、`publicationBatcher` 的构造门/映射回收/`closed` 栅栏——22 号的新 batcher 照此形态承载于新文件）
- `internal/session/hub.go` 的 `PresenceRecipients` + `internal/session/client.go` 的 `SendAsync`（flush 投递路径——17 号的非阻塞入口族）
- `internal/channel/channel_policy.go:46` 的 `Batching *bool` 效果键先例 + `internal/config/config.go` 的 `AuthorizerConfig` 效果 yaml 键（`presence_batching` 照加）+ `server.presence_batching` 块（`BatchingConfig`/`BatchingSettings` 的键族先例——`Resolve` 的 bounds/inflation 校验形态）
- `proto/messageloop/client/v2/service.proto:270-276`（`PresenceBatch{repeated PresenceEvent events = 1}`——已在，零改动）+ 生成代码 `service.pb.go` 的 `OutboundMessage_PresenceBatch`
- `internal/metrics/metrics.go`（`BroadcastBatch*` 指标族先例——`presence_batch_events_total`/`presence_batch_flush_seconds{trigger}` 照加）
- `sdks/go/client.go` + `sdks/go/presence.go`（信封分发与 presence 回调路径——`PresenceBatch` 分支：批内事件逐条走既有回调）+ `sdks/go/*_test.go` 的用例形态
- `sdks/ts/src/index.ts`（TS SDK 的信封分发与 presence 处理器——同形解析；`sdks/ts` 的测试形态）
- 既有测试：`internal/runtime/presence_test.go`（17 号已改轮询断言——`waitForPresenceEventFor`/`resetMessages` 形态，新用例照此）、`broadcast_batcher_test.go`（反压/回收/Close 不变量先例）、`phase_a_remediation`/`cluster_redis_integration` 族的 presence 场景

## 硬性约束

- 只改规格 §2-§4 范围的文件与其测试：`internal/runtime/node.go`（接入点 + 构造门）+ **新文件**（presence batcher——报告形态）、`internal/channel/channel_policy.go` + `internal/config/config.go` + 测试、`cmd/server/envconfig.go`、`internal/metrics/metrics.go`、`sdks/go/{client,presence}.go` + 测试、`sdks/ts/src/index.ts` + 测试。`go.mod` 不动（SDK 的依赖照旧）；proto **零改动**（字段 21 已在）；transport 不动；`internal/session` 只读。
- **14/17/18/15 刚落的面零改动**（准入/非阻塞扇出/回填/O(1) 阈值/攒批默认/投影脏集合/排空协议）；`SendAsync`/`fanOutToRecipients` 的既有形态不改（flush 投递**调用**它们）。
- presence 事件语义零变化：gen、快照自愈、`lastApplied` 会话级去重（03）、逐条 transient 全部照旧——只合帧；GapNotice 不攒批（路径保持逐条）。
- 攒批默认关（`server.presence_batching` nil 块=关——18 号 `server.broadcast` 默认开的形态**反向**）；per-pattern `presence_batching` 覆盖优先于全局；`presence: false` 频道零攒批。
- 双上限满则阻塞沿既有反压链（不丢不缓冲）；本人过滤（本人事件不进自己的批）+ 同编码共享序列化（含本人者单独重编）。
- 不要 `git commit` / `git push`；改动留在工作树。工作树里如有别人的在途改动照「不还原、不修改、不提交」处理。
- gofmt 你改动的文件。
- 测试命令（Redis 已在 127.0.0.1:6379；**DB 不取新号——同包顺序复用**（0-15 全占，见 S1M-17 规格 §5——同包独占号、每测 FlushDB、无 t.Parallel），报告取号与理由）：

  MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/session/... ./internal/runtime/... ./pkg/redisbroker/... ./internal/config/... ./cmd/server/... ./internal/channel/... ./internal/proxy/... -count=1

  go test ./sdks/go/... -count=1
  cd sdks/ts && npm test

  加 `go build ./...` 全绿 + `golangci-lint run` 0 issues + **`-race` 复跑**（`go test ./pkg/redisbroker/ ./internal/runtime/ ./internal/session/ -race -count=1`——主 agent 的验收电池门禁）+ 基线复跑（`go test ./pkg/redisbroker/ -run '^$' -bench BenchmarkRedisBrokerPublish -benchtime=100x`、`go test ./internal/runtime/ -run '^$' -bench BenchmarkResumeRemote -benchtime=5x`——须 MESSAGELOOP_TEST_REDIS_REQUIRED=1；不得回退）。

## 完成报告（必须交回，中文）

1. 改动文件清单（含新增）
2. 测试命令与输出尾行（原文粘贴；含 -race 复跑、两 SDK 测试与基线输出行）
3. 与规格的任何偏差及理由（尤其：presence batcher 的载体文件与四件套形态（与 broadcast_batcher 的逐项对照）；接入点在 deliverPresenceEvent 的确切位置（事件元数据结构、excludeSession 语义交互）；flush 投递的序列化共享与单独重编的实现形态；反压链路（阻塞点与背压度量）；max_batch_bytes 的校验形态（inflation/预算门取形）；policy `presence_batching` 键的接线；SDK 两端的解析形态与测试；指标四 trigger 的计数点；DB 复用取号；既有测试复跑清单）
````

---

主 agent 验收提示（不随 PR 派发）：

- 默认关（nil 块零行为变化）；policy 覆盖优先序；`presence: false` 零攒批。
- 四件套：窗口/双上限（trigger 标签）/阻塞反压不丢/回收 30s/Close 幂等扫尾。
- gen 序进批；本人过滤 + 共享序列化（帧字节相等断言 + 单独重编正确）；GapNotice 仍逐条。
- 事件语义零变化（03 的 lastApplied 去重用例全量复跑）。
- 两 SDK：批内逐条回调、混合帧同处理、`go test ./sdks/go/...` + `npm test` 绿。
- 14/17/18/15 的面零改动；电池：五树 + SDK 两套 + **`-race` 三包** + 双基线。
- DB：不取新号，报告复用号。