# S1M-22 规格 — presence 可选攒批（batcher + 两个 SDK 的 presence_batch 解析）

| 字段 | 值 |
| --- | --- |
| 状态 | 待实施（规格完成；**派发须在 S1M-15 验收落地后**——node.go/config/cmd 文件面重叠，串行。行号基于工作树 = 15 号落地后形态，grep 重锚） |
| 设计依据 | [百万并发集群设计](../2026-12-26-million-connection-cluster.md) §3.4:354（presence 攒批全文：四件套镜像/双上限/反压/回收/Close 幂等/gen 序/本人过滤/共享序列化/全局开关三键/GapNotice 不攒批）、:363（大频道压力算术：presence 是第一压力源——攒批把每订阅者帧率从事件率压到窗口倒数，默认 100 ms → ≤10 帧/s）、:367/:374-376（channel policy 的 `presence_batching` 覆盖与部署样例）、:440/:446（配置表）、:458（`presence_batch_events_total`/`presence_batch_flush_seconds{trigger}` 指标——trigger: window / size / bytes / shutdown）、:519（PR 表：0.6 人周 R2）、:551（依赖 05 协议臂 + 17 非阻塞扇出入口——均已落；SDK 部分排 06 后——已落）、:361（攒批窗口算术） |
| 依赖 | S1M-05（`ad65c2e`：`OutboundMessage_PresenceBatch` 字段 21 + `PresenceBatch{events: 1}` 消息**已在 proto**——本 PR **零 proto 改动**）、S1M-06（SDK retry_after/抖动已落）、S1M-17（`d9f7d0e`：presence 扇出的非阻塞入口 `SendAsync`——攒批 flush 的投递路径）、18（攒批投递的 batcher 家族先例——镜像对象） |
| 列车 | R2（0.6 人周；文件面：`internal/runtime/{node,presence_batcher? 新文件}.go` + 测试、`internal/channel/channel_policy.go`（`presence_batching` 效果键）+ `internal/config/config.go` + 测试、`cmd/server/envconfig.go`、metrics 定义处、`sdks/go/{client,presence}.go` + 测试、`sdks/ts/src/index.ts` + 测试——与 15 重叠串行（node/config/cmd）） |

## 1. 问题（行号 = 15 号落地后的工作树，grep 重锚）

- **presence 逐事件逐订阅者一帧**：`deliverPresenceEvent`（`node.go` ~:1955-2003）→ `fanOutToRecipients`（17 号后非阻塞 `SendAsync`）——每个 join/leave 对每个非临时订阅者各发一帧。:363 的算术：presence 开启、未攒批的 1 万房 50 join/s = 50 万帧/s 集群投递（投递预算的 1/10）；万人涌入 ≈ 10⁸ 帧总量（1/3 预算）。攒批把每订阅者帧率从事件率压到窗口倒数（默认 100 ms → ≤10 帧/s），万人涌入从每订阅者约 10⁴ 帧降到约 600 帧。
- **SDK 不识别 `presence_batch`**：`OutboundMessage_PresenceBatch`（字段 21）已在 wire，两个 SDK 的信封分发都没有该分支——攒批帧会被丢弃或当未知信封处理。
- **policy 无 `presence_batching` 键**：大频道治理（:367/:374-376）需要按 pattern 覆盖（`presence: true` + `presence_batching: true` 的形态二）；效果引擎（`internal/channel/channel_policy.go:46` 的 `Batching *bool` 先例）缺该键。

## 2. 服务端攒批（§3.4:354——镜像攒批投递的四件套）

- **接入点**：`deliverPresenceEvent` 在构造逐事件 `out` 信封**之前**把事件交给 per-channel accumulator（事件元数据：ch、evt、gen、excludeSession）；窗口/上限触发 flush。flush 的投递走 `PresenceRecipients(ch)` 快照 + 17 号的**非阻塞入口**（`SendAsync` 同族——不再有逐事件写确认）；每频道事件按 **gen 序**进批。
- **四件套（镜像 `broadcast_batcher.go` 的 accumulator/flusher 形态，新文件承载——报告形态）**：
  - 每频道 accumulator + flusher goroutine（首事件起窗、阈值即刷——同 `channelAccumulator.run` 的双态 timer 形态）；
  - **双上限**：`max_events` 64 / `max_batch_bytes` 16 KiB——满则**阻塞 flusher 上游沿 broker 既有反压链传回**（与攒批投递同语义；transient 无追平、丢失靠下一条事件或快照自愈——与现有 occupancy 丢失语义一致，不引入新缓冲策略）；
  - **闲置回收 30 s**（IdleReap）；
  - **Close 幂等 + 扫尾 flush**（对齐 batchCloseWaitTimeout 有界形态）。
- **本人过滤与共享序列化**：「本人不收自己的 join/leave」逐收件人过滤——**批内不含本人事件的订阅者共享按 wire 编码序列化一次的帧**（按编码一次编组——镜像 hub 广播的编码共享）；**含本人事件的少数订阅者单独重编**（剔除本人事件后的批）。excludeSession 语义保留（事件主体的会话本来就不在其本人批内——与 excludeSession 的现有语义合一处理，agent 调查并报告精确交互）。
- **GapNotice 不攒批**（稀有、信号帧——路径保持逐条）。
- **指标**：`presence_batch_events_total`（进批事件数）、`presence_batch_flush_seconds{trigger}`（trigger: window / size / bytes / shutdown——对齐攒批投递的 `BroadcastBatch*` 指标形态）。
- presence 事件本身逐条 transient 的**语义不变**：gen、快照自愈、`lastApplied` 会话级去重（03）全部照旧——**只是合帧**；客户端按事件 gen 去重继续成立（批内事件带各自 gen）。
- 边界（16 号记的可选精化——本 PR 不做）：事件主体不在本节点时无会话状态可去重，按 gen 直接投递、可能双收 join/leave——at-least-once 可容忍，per-channel gen 水位线精化仍为非目标。

## 3. 配置与 policy（§3.4:354/:374-376）

- **`server.presence_batching` 块（nil = 关，默认关）**：`max_delay` 默认 100 ms（**Validate (0, 1s]**——每订阅者帧率 ≤ 窗口倒数）、`max_events` 默认 64（≥2 的 bounds 同攒批投递）、`max_batch_bytes` 默认 16 KiB（**Validate：max_batch_bytes ≤ max_message_size**——设计写「2× ≤ max_message_size」按 wire 膨胀因子的保守界——agent 按 batcher 的帧预算门先例（`Resolve` 内的 inflation 校验）取形并报告）；duration/int 解析 + envconfig 键（`server.presence_batching.max_delay` 等）。
- **channel policy `presence_batching` 效果键**（`internal/channel/channel_policy.go` 的 `Batching *bool` 先例 + config 的 `AuthorizerConfig` 效果 yaml 键）：per-pattern `true/false` 覆盖；默认跟随全局开关；`presence: false` 的频道零扇出（无事件可攒——与治理形态一互斥）。
- 接线：`cmd/server`（envconfig + Node 的 batcher 构造门——镜像 18 号的 `server.broadcast` 形态：nil 块=关（本 PR 默认关）、块存在且无显式关即构造）。

## 4. 两个 SDK 的 `presence_batch` 解析（:519）

- **Go SDK**（`sdks/go/client.go` 的信封分发 + `presence.go`）：新增 `PresenceBatch` 分支——批内事件**逐条走既有 PresenceEvent 回调路径**（gen 序即批内序——SDK 的 presence 回调与去重语义零变化；单事件帧与批帧混合到达时同一处理）。测试：单批/混合/空批（不回调）/gen 序保持。
- **TS SDK**（`sdks/ts/src/index.ts`）：同形（批内事件逐条走既有 presence 处理器）。测试：`npm test`。
- **不新增 SDK API**：批帧对应用透明（只是合帧投递）；文档注释说明帧率语义。

## 5. 测试与验收

- **服务端（internal/runtime）**：窗口触发（max_delay 内 flush）、上限触发（events/bytes 两路——trigger 标签断言）、满则阻塞反压（不丢）、闲置回收 30 s、Close 幂等 + 扫尾 flush、**gen 序进批**（乱序到达同频道时批内按 gen）、**本人过滤**（本人事件不进自己的批；含本人事件的订阅者单独重编且批正确）、**共享序列化**（同编码订阅者共享字节——帧字节相等断言）、GapNotice 不进批（仍逐条）、`presence: false` 频道零攒批、policy 覆盖（per-pattern 开/关优先于全局）、开关默认关（nil 块零行为变化）、指标计数（events_total/flush_seconds{trigger} 四值）。
- **配置**：三键解析/默认/bounds（max_delay (0,1s]、max_events ≥2、max_batch_bytes ≤ max_message_size 的校验形态）；env 覆盖。
- **SDK Go**：`go test ./sdks/go/...`（新增解析用例 + 既有 presence 用例全量复跑）。
- **SDK TS**：`cd sdks/ts && npm test`（解析用例——agent 调查现有测试形态照加）。
- **集成（Redis REQUIRED，同包复用——不取新号）**：攒批开 + 恢复/实时混合路径的端到端（受控小规模——单频道多订阅者 join 风暴 → 每订阅者帧数 ≤ 事件数/窗口——agent 定形态）。
- **门禁**：五树 suite + `go test ./sdks/go/...` + `cd sdks/ts && npm test` + `go build ./...` + gofmt + lint 0 + **`-race` 三包** + 双基线不回退。
- **DB**：不取新号——同包顺序复用规则（0-15 全占，见 [S1M-17 规格](s1m-17-nonblocking-fanout.md) §5），报告取号与理由。

## 6. 非目标

- Cell 配置与 WRONG_CELL（19）；排空/应答长连接/鉴权缓存（15——串行前置）。
- proto 改动（零——字段 21 已在）；SDK 新 API（零——对应用透明）。
- GapNotice 攒批（不攒——信号帧）；presence 事件语义变化（gen/快照自愈/去重全部照旧——只合帧）。
- per-channel gen 水位线精化（16 号可选精化——事件主体不在本节点的双投递可容忍）。
- presence 快照 cap / survey 闸门（20 号治理面）。
- 自适应窗口或按负载调节（固定窗口 + policy 覆盖——不加自适应代码）。