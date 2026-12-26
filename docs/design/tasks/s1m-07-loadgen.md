# S1M-07 规格 — cmd/loadgen 压测客户端与三个基准

| 字段 | 值 |
| --- | --- |
| 状态 | 实施（2026-12-26 派发） |
| 设计依据 | [百万并发集群设计](../2026-12-26-million-connection-cluster.md) §5.1（PR 行 504）、§5.3 装置与验收（662-665）、§3.8 指标口径（463）、§7 压测场景（747-759，本 PR 只做工具不跑场景） |
| 依赖 | —（串行链：`internal/session` 基准写在 S1M-04 之后的树上；与在途工作零文件冲突，全部为新增文件 + go.mod） |
| 列车 | 工具（M0 证据链前段；S1M-08 基线报告消费本 PR 的输出） |

## 1. 问题

- §7 的全部压测场景（稳态百万、节点 kill、故障转移、滚动发布、万人房间 ×3、分区混沌）需要一台可复用的压测客户端；仓库当前没有任何压测工具（`cmd/` 只有 server；`_examples/` 只有演示与 10 步 e2e）。
- 设计的三条热路径声明需要基线数字回填 §1.2 包络（设计自述"没有任何压测数据"）：发布 1 往返（S1M-02 已落地）、Hub 广播扇出、跨节点 resume。基线基准 + loadgen 是 M0（S1M-08）的输入。

## 2. cmd/loadgen（新增，根模块）

### 2.1 模块接线

- 根 `go.mod` 增加 `require github.com/deeplooplabs/messageloop/sdks/go` + `replace github.com/deeplooplabs/messageloop/sdks/go => ./sdks/go`（同仓自引用；先例：`go.mod:5` 的 protocol replace）。`go.sum` 相应更新。
- **不修改 `sdks/go` 任何文件**——loadgen 只用其公开面：`Dial` / `DialGRPC`、`WithClientID`、`WithToken`、`WithAutoReconnect(true)`（重连 backoff 用已落地的全抖动默认值）、`PublishWithAck`、`OnMessage` / `OnError` / `OnReconnecting` / `OnReconnected`、`SessionID`。

### 2.2 命令行（stdlib `flag`，惯例照 `_examples/chatroom/cmd/goclient/main.go:29`）

`-endpoint`（默认 `ws://127.0.0.1:9080/ws`；裸 host:port 视为 gRPC，与 SDK `addrScheme` 的归类一致）、`-conns`（默认 100）、`-ramp`（连接/秒；默认 0 = 立刻全连）、`-sub-per-conn`（默认 1）、`-pub-rate`（每秒总发布数；默认 0 = 纯连接浸泡）、`-room-size`（默认 10000）、`-churn`（每分钟断开重连的连接比例 %；默认 0）、`-duration`（默认 60s）、`-admin-addr`（Server API gRPC 地址，churn 用；空 = churn 视为 0 并在配置了 churn 时报错退出）、`-admin-token`（Server API Bearer）、`-json`（单行 JSON 报告，S1M-08 消费；默认人类可读文本）。

### 2.3 通道模型（房间 + 独占）

- 房间数 `R = ceil(conns / room_size)`；连接 `i` 订阅房间频道 `loadgen:room:<floor(i/room_size)>`（房内恰 room_size 人共享——万人房间的压力形态）。
- `sub-per-conn > 1` 时，连接 `i` 额外订阅 `sub-per-conn - 1` 个独占频道 `loadgen:conn:<i>:<k>`；独占频道承载订阅状态与 resume 成本，**不承载发布流量**。
- 发布流量只进房间频道：`-pub-rate` 总速率在房间集合上 round-robin（连接编号轮转），发布者随机取已连接客户端；载荷 JSON `{user, seq, sent_at_unix_nano}`——e2e 延迟 = 接收方 `now - sent_at`。跨机部署时钟偏差是已知口径限制（依赖 NTP），README 注明。
- 每连接独立身份：user `loadgen-user-<i>`、ClientID `loadgen-conn-<i>-<attempt>`（重连后新 attempt 便于对账）。

### 2.4 churn（断开-重连）

- 每分钟取 `round(churn% × 存活连接数)` 个连接，经 Server API `Disconnect(user, code=3400, reason="loadgen churn")` 踢断；SDK `AutoReconnect` 自动 resume（与 e2e phase 10 同路径：`_examples/chatroom/cmd/e2e/main.go:534-560`）。
- Server API 客户端接线照 `_examples/chatroom/internal/chatroom/serverapi.go:29` 的 `NewAPIClient(ctx, addr, token)`（grpc.NewClient + `authorization: Bearer` metadata，:50）；协议类型 `serverv2.APIServiceClient`（`internal/serverapi/api_handler.go:210` 是服务端 Disconnect 入口）。
- code 3400：非终态、可 resume（3515/3516 会带 retry_after 改变节奏，3500 拒 resume——都不是 churn 想测的形态）。

### 2.5 观测面（全部挂在 SDK 回调上）

- **断连码计数**：`OnError` → `errors.As(err, *DisconnectError)` → 按 `Code` 计数（终态/可重连分组汇总）。
- **重连次数**：`OnReconnecting` 计数（含每次 attempt）。
- **resume 延迟**：断开检出（`OnError` 出现断连错误或收流错误）→ `OnReconnected` 触发的时间差，直方图。
- **e2e 延迟**：`OnMessage` 收到时间 − `sent_at_unix_nano`（载荷内），直方图。
- **每频道 seq gap**：`Message.Metadata["offset"]`（十进制字符串；`message.go:319-324` 仅 Position.Offset 置位时存在）按频道相邻差分 `> 1` 计 gap；输出聚合三数（总 gap 数、受影响频道数、单频道最大 gap 数）——不逐频道打印（10 万频道打印没有意义）。
- 直方图：自建对数桶（10µs → 30s），报告各桶计数 + p50/p90/p99/p99.9；**不引新依赖**。
- 收尾：`-duration` 到点或 SIGINT/SIGTERM → 停 ramp/发布/churn，等 `OnReconnected` 稳定（上限 10s）→ 报告。报告字段：uptime、conns_established/conns_active、按码断连计数、reconnects、resume 延迟直方图、e2e 延迟直方图、seq gap 聚合、发布总数、订阅总数。

## 3. 三个基准（设计 §5.3 验收行 665）

### 3.1 BenchmarkHubBroadcastPublications（`internal/session/hub_bench_test.go` 新增）

- sub-bench `S=100 / 1000 / 10000 / 30000`；入口 `Hub.BroadcastPublications`（`hub.go:416`，单条委托 `hub.go:403`）。
- 装置照 `TestHub_BroadcastPublication`（`hub_test.go:467-496`）：S × `newTestClientWithTransport` + `AddSub` 同一频道；transport 用**无记录丢弃版**（Write 即返回）替代记录型 `mockTransport`（`hub_test.go:22-89`）——30k 会话 × b.N 帧的记录会吃内存；装置细节可自 `newTestClientWithTransport`（`hub_test.go:95-114`）与 `fakeRuntime`（`fake_runtime_test.go:57-68`）取。
- 每 sub-bench：建装置 → `b.ResetTimer` → b.N × `BroadcastPublication(ch, 预构建 pub)`；`b.ReportAllocs`。S=30000 下 publish 侧 1 次、扇出侧 S 次（含 ≤8 串行 / >8 并行两条路径，`hub.go:513` / `625-645`）。

### 3.2 BenchmarkRedisBrokerPublish（`pkg/redisbroker/redis_publish_bench_test.go` 新增）

- Redis 接入照 `requireCommandBusRedis`（`cluster_command_bus_test.go:217-251`，`redistest.SkipOrFatal` 语义：本地缺 Redis 则 skip，`MESSAGELOOP_TEST_REDIS_REQUIRED=1` 则 fail）；`New(redisCfg)`（`redis.go:154`）。
- 单 goroutine：b.N × `broker.Publish(ch, 256B binary pub)`（每发布恰 1 往返，S1M-02 后 `redis.go:526-527` publishScript）；`b.ReportAllocs`。ns/op = 含本地 127.0.0.1 往返的单发布成本——M0 的发布路径基线。

### 3.3 BenchmarkResumeRemote（`internal/runtime/cluster_resume_bench_test.go` 新增）

- 装置照 `TestClusterRedis_RemoteResumeTakeover`（`cluster_redis_integration_test.go:253-362`）+ `newClusterRedisTestNodeWithConfig`（`:711-754`）双节点 + Redis directory；`requireClusterRedis`（`:664-706`，DB 15）。
- sub-bench `subs=1 / 10 / 50`；每迭代：`b.StopTimer` → nodeA 造会话（connect + 订阅 subs 个频道）→ 计时段：nodeB `HandleMessage(connect{SessionId})` 走完 resume 全路径（`cluster_resume.go:33` `resumeRemoteSession` → CAS 抢租约 `:98` → 跨节点接管 `requestSessionTakeover :206-220` → `restoreSessionSubscriptions :249`）→ `b.StopTimer` → 清理（`DeleteSessionLease` + snapshot 删除 + 两端 close），防 b.N 迭代的 Redis 键堆积；`b.ReportAllocs`。

## 4. 测试与验收

- `cmd/loadgen` 单测（`loadgen_test.go`）：房间模型（R 计算、每连接房间归属、独占频道命名）、seq gap 差分、对数桶分位、报告渲染（`-json` 输出可被 `encoding/json` 反解为报告结构）、flag 默认值。
- 既有测试零改动、全绿；`go build ./...`（根模块）+ `cd sdks/go && go build ./...` 全绿；gofmt。
- 基准冒烟（验收人复跑）：`go test ./internal/session/ -bench BenchmarkHubBroadcastPublications -benchtime=10x`、`go test ./pkg/redisbroker/ -bench BenchmarkRedisBrokerPublish -benchtime=100x`、`go test ./internal/runtime/ -bench BenchmarkResumeRemote -benchtime=5x`（Redis 在 127.0.0.1:6379）各跑通即视为形态正确；正式取样是 S1M-08 的事。
- 整机冒烟（手动，README 记录命令）：`go run ./cmd/server --config config.yaml`（memory broker、require_auth 关）+ `go run ./cmd/loadgen -conns 50 -duration 10s -sub-per-conn 2 -pub-rate 20 -room-size 10` → 报告计数非零、无 panic；churn 形态 `-churn 20 -admin-addr ...` 手动验证一次。

## 5. 非目标

- 不执行 §7 场景矩阵（稳态百万、节点 kill、故障转移、万人房间三形态、分区）——S1M-08 / S1M-21。
- QUIC / KCP 不进 loadgen（设计 §7 末段：与 WS/gRPC 共用 Session/Hub/broker 路径，差异只在传输层内部）。
- 不修改 `sdks/go`（公开面够用；缺的钩子已在规格 §2.1 列明替代路径）。
- 不做多进程协调（多 loadgen 进程按设计 §5.3 装置表独立跑）；不做 Prometheus 指标导出（报告自包含）。
- 不动 `internal/session` / `internal/runtime` / `pkg/redisbroker` 的产品代码——基准文件全部是新增 `_test.go`。