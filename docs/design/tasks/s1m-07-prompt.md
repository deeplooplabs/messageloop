# S1M-07 第三方实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

依赖 S1M-04（`internal/session` 基准的串行前序）——已提交（`a62361d`）；在当前工作树状态上开做（树里只剩两条不属于本任务的改动，见硬性约束末两条）。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **S1M-07（cmd/loadgen 压测客户端 + 三个基准）**。唯一规格书（必须先通读再改代码）：

docs/design/tasks/s1m-07-loadgen.md

背景设计（只读）：docs/design/2026-12-26-million-connection-cluster.md §5.3「装置与验收」（662-665）、§3.8 可观测性（463 行）、§7 压测场景（本 PR 只做工具、不跑场景矩阵）。

## 动手前先读

- 规格书 §2–§3 引用的全部锚点：
  - `go.mod`（5 行 protocol replace 先例）、`sdks/go/go.mod`（独立模块）
  - `sdks/go/client.go`：Dial/DialGRPC（:282/:305）、reconnectLoop（:2487-2581）、handleConnected/OnReconnected 触发点（:933-940）
  - `sdks/go/options.go`：Options 与 WithAutoReconnect（:196）/WithClientID 等
  - `sdks/go/message.go`：Message.Metadata（:356-367，offset 字段 :319-324）
  - `sdks/go/disconnect.go`：DisconnectError 结构（:40-45）与码常量
  - `_examples/chatroom/cmd/goclient/main.go`（stdlib flag 惯例）、`_examples/chatroom/cmd/e2e/main.go:532-560`（churn 同款 server-side kick → auto resume）
  - `_examples/chatroom/internal/chatroom/serverapi.go:29/:50`（Server API 客户端形态：NewAPIClient + Bearer metadata）
  - `internal/session/hub_test.go:467-496`（广播基准装置模型）、`:22-114`（mockTransport / newTestClientWithTransport）、`fake_runtime_test.go:57-68`
  - `pkg/redisbroker/cluster_command_bus_test.go:217-251`（requireCommandBusRedis）、`history_test.go:47-58`（broker 构造与 Publish 用法）
  - `internal/runtime/cluster_redis_integration_test.go:253-362`（resume 装置）、`:711-762`（newClusterRedisTestNodeWithConfig / requireClusterRedis :664-706）
  - `internal/session/hub.go:403-416`（BroadcastPublication 入口）
  - `internal/runtime/cluster_resume.go:33-249`（resume 全路径）
- 规格书 §2 的通道模型与 §2.5 观测面定义

## 硬性约束

- 只做规格 §2–§4 范围内的文件：根 `go.mod` / `go.sum`（require+replace sdks/go）、`cmd/loadgen/**`（新增）、`internal/session/hub_bench_test.go`（新增）、`pkg/redisbroker/redis_publish_bench_test.go`（新增）、`internal/runtime/cluster_resume_bench_test.go`（新增）、`cmd/loadgen/loadgen_test.go`（新增）、`cmd/loadgen/README.md`（新增，整机冒烟命令与口径注明）。规格 §5 非目标之外的事一件不做。
- **不修改 `sdks/go` 的任何文件**；不修改任何产品代码（基准全是新增 `_test.go`）。
- 工作树里有两条不属于本任务的未提交改动（`docs/design/README.md` 的一行索引 + `docs/design/2026-12-26-protocol-release-review.md`）——不还原、不修改、不提交它们。
- 不要 `git commit` / `git push`；改动留在工作树。
- gofmt 你改动的文件。
- 测试命令（Redis 已在 127.0.0.1:6379）：

  cd sdks/go && go build ./... && cd ../.. && go build ./... && MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./cmd/loadgen/... ./internal/session/... ./pkg/redisbroker/... ./internal/runtime/... -count=1

  以及三个基准冒烟（各跑通即形态正确，正式取样是 S1M-08 的事）：

  go test ./internal/session/ -run '^$' -bench BenchmarkHubBroadcastPublications -benchtime=10x
  go test ./pkg/redisbroker/ -run '^$' -bench BenchmarkRedisBrokerPublish -benchtime=100x
  go test ./internal/runtime/ -run '^$' -bench BenchmarkResumeRemote -benchtime=5x

- 既有测试**不改动**、全绿（三个被挂基准的包的既有用例尤其）。

## 完成报告（必须交回）

1. 改动文件清单（含新增）
2. 测试命令与输出尾行（原文粘贴；含三个基准冒烟的输出行）
3. 与规格的任何偏差及理由（尤其：go.mod require+replace 的最终形态；丢弃版 transport 的做法；churn 的 Server API Disconnect 参数形态；直方图桶界）
````

---

主 agent 验收提示（不随 PR 派发）：
- `go build ./...`（根）+ `cd sdks/go && go build ./...`（模块未受扰动）。
- go.mod diff 只含 require+replace sdks/go 两处 + go.sum；无其他意外条目。
- 三基准的装置正确性（对照规格锚点：hub 装置 / broker 单往返 / resume 路径覆盖 CAS+takeover+restore 全程）。
- loadgen 通道模型与报告字段清单逐项对规格 §2.3–§2.5；`-json` 可反解。
- 既有测试三包全绿（-count=1）。