# S1M-16 第三方实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

依赖：无前置 PR；同包串行——S1M-13 落地验收后派发本 PR（你的树已含 13 的全部改动；规格行号是 13 之前的锚，先 grep 重锚再动手）。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录（工作目录）：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **S1M-16（实时总线分片与 `Receive()` 循环、`pool_size`）**。唯一规格书（必须先通读再改代码）：

docs/design/tasks/s1m-16-live-bus-sharding.md

背景设计（只读）：docs/design/2026-12-26-million-connection-cluster.md §3.4 实时总线（334-339）与 pool_size（355）、§2.1 #10（73）、§5.3 热路径阶段（685-690）、§8（769/772）。

## 动手前先读

- `pkg/redisbroker/pubsub.go` 全文（`pubsubBufferSize` :20 / `deliveryWorkers` :27 / `liveControlChannel` :40、`liveOp` + `enqueueLiveOps`/`applyLiveOp`/`completePendingLiveOps` :61-174、`isLiveActive`/`setLiveActive` :174-199、`liveDesiredLocked`/`liveDiffLocked` :199-262、`rebuildLiveSubs` :262-286、`deliveryWorkerIndex`/`dispatch`/`dispatchOccupancy` :320-377、degraded 家族 :377-437、`runPubSubWithRetry` :438-457、`runPubSub` :465-575（本 PR 的核心重构对象）、`catchUpMissed` :600-661 与 catch-up 家族 :661-784、`deliverOnce` :829-875、`setActivePubSub` :944-958）
- `pkg/redisbroker/redis.go`（`redisBroker` 结构 :27-136：`readyCh`/`readyOnce` :56-59、`activePubSub` :123-126、`liveOps` :132-136；Start/Shutdown 与 broker 生命周期）
- `pkg/redisbroker/options.go`（`defaultPoolSize` :51、`PoolSize`/`MinIdleConns` :71-72/105-106/143-147、键前缀面）
- `pkg/redisbroker/pubsub_test.go`（`newTestRedisBroker` 家族——无 Redis 的进程内测试；`:743` lastOffsets/dense seq、`:848` catch-up middle gap——适配面）
- `internal/config/config.go`（RedisConfig 段 + Validate）、`cmd/server/envconfig.go`（broker.redis 键面）
- 既有 Redis 型集成测试的 DB 取号惯例（8-15 已被占用——新测试取 0-7 内未占段并报告）

## 硬性约束

- 只改规格 §2-§5 范围的文件与其测试：`pkg/redisbroker/{pubsub,options,redis}.go`（+ 新测试文件）、`internal/config/config.go`、`cmd/server/envconfig.go`（如需）+ 测试文件。`go.mod` 不动（无新依赖）。
- 规格 §6 非目标之外一件不做（尤其：不动 `deliverOnce` 锁模型；不做扇出非阻塞化——17；不做攒批——18；不碰命令总线/收件箱——15 的面）。
- 同频道有序不变式（一条频道只经过一条连接、一个 worker）与 `deliverOnce` 跨连接去重是本 PR 的两条硬语义——测试必须钉住。
- 既有测试的改动仅限规格 §5 列出的适配面；断言属性等价转移（单连接构造改经 K=1/分片等价路径，断言不变）。
- 工作树里 `docs/design/README.md` 一行与 `docs/design/2026-12-26-protocol-release-review.md` 是别人的在途改动——不还原、不修改、不提交。
- 不要 `git commit` / `git push`；改动留在工作树。
- gofmt 你改动的文件。
- 测试命令（Redis 已在 127.0.0.1:6379；新测试 DB 避开 8-15）：

  MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./pkg/redisbroker/... ./internal/runtime/... ./internal/session/... ./internal/config/... ./cmd/server/... -count=1

  加 `go build ./...` 全绿 + `golangci-lint run` 0 issues + 基线复跑（`go test ./pkg/redisbroker/ -run '^$' -bench BenchmarkRedisBrokerPublish -benchtime=100x`、`go test ./internal/runtime/ -run '^$' -bench BenchmarkResumeRemote -benchtime=5x`——须 MESSAGELOOP_TEST_REDIS_REQUIRED=1）。

## 完成报告（必须交回，中文）

1. 改动文件清单（含新增）
2. 测试命令与输出尾行（原文粘贴；含基线复跑输出行）
3. 与规格的任何偏差及理由（尤其：K 连接 runner 的最终形态（per-connection struct 拆分 vs 共享字段表）；`liveOps` 的分流与排队形态；Ready 全连接 ack 的实现；阻塞 `Receive()` 的迁移细节（go-redis 的 ChannelWithSubscriptions 依赖哪些路径——订阅 ack 确认怎么办）；输出缓冲预检的形态与告警通道；新测试的 DB 取号；degraded 家族的按连接化程度）
````

---

主 agent 验收提示（不随 PR 派发）：

- K 连接固定性：同频道/同 pattern 重连前后同连接（哈希钉住）；一条频道一条连接一个 worker。
- 逐连接子集：兴趣派生、liveOp 分流、catch-up 只覆盖自己、断一条连接其余零中断（集成断言）。
- 阻塞 `Receive()`：1024 缓冲路径删除；订阅 ack 确认语义（`*redis.Subscription` 分发）保留——`applyLiveOp` 的动态订阅确认链等价存在。
- `deliverOnce` 跨连接去重（exact+pattern 双连接不双收）；`PublishTransient` 同型双投不变。
- Ready = 全连接 ack；K=1 退化等价；`pool_size` 32 与 `live_connections` 默认 4/范围 1-64 全链路注入。
- 输出缓冲预检：值 0 → 告警；CONFIG 禁用 → 跳过不失败。
- 既有 pubsub 测试断言不变（K=1 等价路径）；基线不回退。