# S1M-16 规格 — 实时总线分片与 `Receive()` 循环、`pool_size`

| 字段 | 值 |
| --- | --- |
| 状态 | 待实施（规格完成；**串行派发**：S1M-13 落地验收后接 16——同包 `pkg/redisbroker` 不同文件，但实施 agent 互跑同包测试会撞 WIP；13 落地树为准重锚） |
| 设计依据 | [百万并发集群设计](../2026-12-26-million-connection-cluster.md) §3.4 实时总线（334-339）与 `pool_size`（355）、§2.1 问题 #10（73：单连接/1 消费循环/缓冲 1024 静默丢）、§5.3 热路径阶段（685-690：投递 p99 与 seq gap 门禁）、§8 不做（769/772：数据面 Slot 分片与节点间 mesh——16 是同一 Redis 的连接分片，不碰）、§9 改动面（`node.go`/`recover.go`/`broadcast_batcher.go`/`defaults.go` 之外的 pkg/redisbroker 行） |
| 依赖 | 无前置 PR（PR 表"—"）；同包串行：S1M-13（在途——落地后派发） |
| 列车 | R2（1.0 人周；`pkg/redisbroker/pubsub.go`/`options.go` 独占——hub.go/session.go 链不涉及（那是 17），`internal/config` 只加键） |

## 1. 问题（行号 = 当前树 `0ca6d84`；13 落地后重锚）

- **单连接模型**：`activePubSub`（`redis.go:123-126`）单条 pub/sub 连接；`runPubSub`（`pubsub.go:465-575`）单消费循环（订阅确认 + 兴趣重建 + 消息分发 + JSON 解码都在一个 goroutine）——单节点入站消息有吞吐上限（§2.1 #10）。
- **1024 缓冲满即静默丢**：`ChannelWithSubscriptions(WithChannelSize(pubsubBufferSize))`（`pubsub.go:497`、`pubsubBufferSize=1024` `:20`）——突发时丢消息，只靠 seq gap 的 GapNotice 暴露。
- **`pool_size` 默认 10**（`options.go:51`）——设计 :355 改 32。
- 无输出缓冲上限预检：背压链缺 `client-output-buffer-limit pubsub` 的部署前提检查。

## 2. K 连接实时总线（§3.4:334-339）

- **`broker.redis.live_connections` 默认 4，范围 1–64**（校验拒绝越界；K=1 时行为退化为今天的单连接——兼容既有测试的构造路径）。
- **频道→连接固定**：`fnv1a(channel) % K`；通配 pattern 按 `fnv1a(pattern) % K`——重连前后订阅不漂移（同频道始终同一条连接）。**同频道有序契约不变**：一个频道只经过一条连接、一个 delivery worker（16 个 worker 按频道哈希——`deliveryWorkerIndex` `pubsub.go:320` 已有），单频道顺序保持。
- **每条连接**：自己的兴趣子集（`liveDesiredLocked` `:199-231` 的分片视图：exact 频道与 pattern 各自哈希归属）、自己的 `runPubSub` 循环（控制通道订阅确认 → 自己子集的 `rebuildLiveSubs` → 消费分发）、自己的 catch-up（`catchUpMissed` `:600` 只覆盖**自己承载的** exact 频道；wildcard 无 stream 映射不变）。
- **阻塞 `Receive()` 替换 1024 缓冲 channel**：不再静默丢；消费停滞时背压落到 Redis 连接本身。**启动预检**：`CONFIG GET client-output-buffer-limit`（pubsub 段），为 0 则告警（建议值 `256mb 64mb 60`，§3.4:339）；CONFIG 被禁用（Redis 托管/权限）时跳过、不失败。
- **`pool_size` 默认 10 → 32**（`options.go:51` + 显式配置仍可覆盖）。
- **跨连接重复投递是存在的、去重机制已有**（设计 :336 裁决）：Redis 按订阅逐个投递，一个 exact 订阅与一个命中它的 pattern 分属两条连接时各收一次——与今天单连接上 exact+pattern 同时命中的重复同构，语义不变。持久化消息由 `deliverOnce`（`deliverMu` + `lastOffsets`，`pubsub.go:829-875`）串行去重——**broker 全局锁跨连接同样成立**（16 不改 `deliverOnce` 的锁模型）；occupancy 由 gen（`lastApplied`）去重；`PublishTransient` 的同型双投是既有行为，不因分片引入。

## 3. 结构改造（形态由 agent 定，报告说明；不变式固定）

- `activePubSub` 单字段 → K 连接管理：每连接一个 runner（`pubsub` + 自己的待确认 liveOp 表 + 自己的兴趣子集派生）；`redisBroker` 持连接表与 K 的构造期取值（重连不改 K——订阅不漂移的前提）。
- **`liveOps` 分流**：一条订阅变更（subscribe/unsubscribe 一个 exact 频道或 pattern）只触达承载它的那条连接（按同一哈希路由）；变更排队与重连重建语义照旧（`:43-45` 注释的 queued-changes-recovered-by-rebuild 模式，按连接各自成立）。`liveOpsBufferSize`（256）与满载计数（`liveOpsDropped`）按连接或全局——agent 定，报告说明。
- **`Ready` 语义**：`readyCh`（`redis.go:56-59`）在**全部 K 条连接的控制通道订阅确认**后关闭（每连接一次 ack；一条连接反复重连不重复计数）。某条连接一直连不上时 Ready 被其 backoff 阻塞——与今天单连接连不上时整个总线不 Ready 同义（严格改善：其余 K-1 条已就绪）。`readyOnce` 语义保持"只 close 一次"。
- **断连重建按连接**：一条连接断开只重订/追平**它的**子集（其余连接不感知——今天全总线断连的最大差异点）；`completePendingLiveOps`/`clearActivePubSub`/`clearAllDegraded` 按连接化，degraded 标记语义（`:377-437`）保持"只降级受影响的频道"。
- 测试便利面（`setActivePubSub` 直写等）按连接化后，既有单连接构造路径（`newTestRedisBroker` + 直接注入 `activePubSub`）等价迁移——**断言属性等价转移**。

## 4. 配置与接线

- `RedisConfig` 新键 `live_connections`（默认 4；Validate 范围 1–64；envconfig 清单 + 测试用例）；`pool_size` 默认值改 32（`options.go` 的 `defaultPoolSize`）——两键均**全链路注入**（`NewOptions`/`newRedisClient` 构造路径确认生效；**无新依赖，go.mod 不动——Dockerfile COPY 面无涉**）。
- 启动预检（§2 的 `CONFIG GET`）失败/禁用不阻断启动；告警进日志与指标（**裁量**：如启动期一次性 gauge/事件日志，agent 定）。
- 预检值形态：`CONFIG GET` 返回的 `pubsub` 行三段值（hard/soft 秒）——只告警不强制值（设计"要求配置"以文档+预检告警承载，S1M-20 进部署文档）。

## 5. 测试与验收

- 单元（无 Redis，`newTestRedisBroker` 家族）：频道→连接哈希固定（同一频道/pattern 重连前后同连接 index）；兴趣子集分片（exact/pattern/`AlsoExact` `:208-220` 各归其连接）；liveOp 分流（一条变更只触达承载连接，未承载连接零感知）；`Ready` 全连接语义；K=1 退化路径与今天等价。
- 集成（Redis REQUIRED，新 DB 取 0-7 内未占段——**8-15 已被 09-11 套件占用，报告取号**）：K 连接端到端（发布 → 承载连接收到 → worker 投递、同频道有序）；跨连接重复投递去重（exact + 命中 pattern 分属两连接 → `deliverOnce` 全局锁成立、客户端不双收）；**断一条连接**只重建其子集（其余连接的频道零中断）；输出缓冲预检（值 0 → 告警路径；CONFIG 禁用 → 跳过）。
- 既有测试适配：`pubsub_test.go` 家族（`newTestRedisBroker` 构造 + `lastOffsets` 与 dense seq `:743`、catch-up middle gap `:848`）——单连接假设的构造改经 K=1 或分片等价路径，断言不变。
- 门禁：`MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./pkg/redisbroker/... ./internal/runtime/... ./internal/session/... ./internal/config/... ./cmd/server/... -count=1`；`go build ./...`；gofmt；lint 0；基线复跑（`BenchmarkRedisBrokerPublish -benchtime=100x`、`BenchmarkResumeRemote -benchtime=5x`）。

## 6. 非目标

- 数据面按 Slot 分片（§8:769——破坏 fenced publish 原子性；16 是同一 Redis 的**连接**分片）与节点间 mesh/中继树（§8:772）。
- 非阻塞扇出与 writer 回填（`MergeMaxWrittenOffset`，B1 §7.2）——S1M-17；攒批默认开启、projection 批量刷新——S1M-18；presence 攒批——S1M-22。
- `deliverOnce` 锁模型改造（全局锁保持——去重跨连接成立正是 16 的前提）。
- 收件箱 MAXLEN / 命令总线连接分片——S1M-15 的面（每发送节点一条应答长连接），非本 PR。
- `NumSubscribers` O(1) 阈值检查（§3.4:350）——S1M-17/18 的 Hub 面。