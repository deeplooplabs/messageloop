# S1M-18 第三方实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

依赖：S1M-16（live bus）、**S1M-17（非阻塞扇出——你的树必须以 17 落地后的 main 为基；17 未落地不派发，行号 grep 重锚）**。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录（工作目录）：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **S1M-18（攒批投递默认开启、projection 批量刷新）**。唯一规格书（必须先通读再改代码）：

docs/design/tasks/s1m-18-batching-default-projection-flush.md

背景设计（只读）：docs/design/2026-12-26-million-connection-cluster.md §3.4:351/:353、§7:621（M4 门禁）。

## 动手前先读

- `internal/runtime/node.go`（batcher 构造门 :243-258——`server.broadcast` nil 块跳过构造，本 PR 改默认构造；Run 投递接线 :350-351、Shutdown Close :377-378；订阅 saga 的 adjust 调用 :714/:719、退订 saga :811/:816——改走脏集合的挂点）
- `internal/runtime/cluster_state.go`（`adjustClusterChannelSubscriptions` :513-517 汇聚点；`defaultClusterQueryProjectionTTL` :20 = 10 min）
- `internal/runtime/cluster_resume.go`（`adjustClusterChannelSubscriptionsTimeout` :25-32 + resume 恢复调用 :390）
- `internal/runtime/cluster_repair.go`（`repairProjections` :360-382——hub 快照 + `ReplaceNodeChannels` 全量替换 + 死主收割；**与脏集合的双重应用竞态**——规格 §3 的一致性协议）
- `pkg/redisbroker/cluster_query_store.go`（`AdjustChannelSubscriptions` :68 的 Lua（HGET+净增量+零删+EXPIRE——脚本本身不改）、`ReplaceNodeChannels` :86、`ListChannels` :110 读者面）
- `internal/cluster/contracts.go`（QueryStore 接口 :110-112——批量方法的形态如走这条路）
- `internal/session/session.go:549/:562` + `internal/session/runtime.go:182`（fence 的 adjust 经 Runtime 面——调用点改造）
- `internal/config/config.go`（`BatchingConfig` :186-200、`Resolve` :411-450 默认值族、Validate 广播段 :1065+）
- 既有测试：`internal/runtime/broadcast_batcher_test.go`（阈值/背压/Close 不变量——默认构造后全量复跑）、config 的 batching 用例、projection/repairer 用例
- **17 号刚落的面（非阻塞扇出/writer 回填/O(1) 阈值）零改动**——node.go/recover.go 行号已被 17 号漂移，先 grep 重锚

## 硬性约束

- 只改规格 §2-§3 范围的文件与其测试：`internal/config/config.go`、`internal/runtime/{node,cluster_resume,cluster_state,cluster_repair}.go`（或新文件承载脏集合/刷新循环——报告形态）、`pkg/redisbroker/cluster_query_store.go` + `internal/cluster/contracts.go`（如走批量接口——noop/内存实现同步）、`cmd/server/envconfig.go` + 测试。`go.mod` 不动、proto 不动、`internal/wire` 不动、transport 不动。
- **17 刚落的面零改动**（非阻塞扇出/回填/阈值/17 的测试）；`sendQueue`/writer 回填面不动；批投递路径排序契约不变（`broadcast_batcher_test.go` 全量复跑通过为证）。
- 既有调用点语义等价：增量最终进 Redis，只是迟到 ≤ interval；修复器对账网原样（节奏/键布局/TTL 不变）；Lua 脚本不改。
- 一致性协议（规格 §3）自证：并发锤击 + 收敛断言；锁序说明（subShard→projectionMu 的 ABBA 风险）。
- 不要 `git commit` / `git push`；改动留在工作树。工作树里如有别人的在途改动照「不还原、不修改、不提交」处理。
- gofmt 你改动的文件。
- 测试命令（Redis 已在 127.0.0.1:6379；**DB 不取新号——同包顺序复用**（见规格 §4 / S1M-17 规格 §5：0-15 全占、同包独占号、每测 FlushDB、无 t.Parallel），报告取号与理由）：

  MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/session/... ./internal/runtime/... ./pkg/redisbroker/... ./internal/config/... ./cmd/server/... -count=1

  加 `go build ./...` 全绿 + `golangci-lint run` 0 issues + **`-race` 复跑**（`go test ./pkg/redisbroker/ ./internal/runtime/ ./internal/session/ -race -count=1`——主 agent 的验收电池门禁）+ 基线复跑（`go test ./pkg/redisbroker/ -run '^$' -bench BenchmarkRedisBrokerPublish -benchtime=100x`、`go test ./internal/runtime/ -run '^$' -bench BenchmarkResumeRemote -benchtime=5x`——须 MESSAGELOOP_TEST_REDIS_REQUIRED=1；不得回退）。

## 完成报告（必须交回，中文）

1. 改动文件清单（含新增）
2. 测试命令与输出尾行（原文粘贴；含 -race 复跑与基线输出行）
3. 与规格的任何偏差及理由（尤其：缺省构造的最终形态；脏集合/刷新循环的载体（新文件 vs 并入 node.go/cluster_state.go）与锁形态；批量接口形态（QueryStore 新方法 vs 节点侧 pipeline 循环）与理由；与修复器替换的一致性协议（吸收窗口界定与锁序、ABBA 风险的规避）；`projection_flush_interval` 的 0 语义选择与理由；Shutdown 排空的有界性；DB 复用取号；既有测试复跑清单）
````

---

主 agent 验收提示（不随 PR 派发）：

- 缺省即攒批：无 `server.broadcast` 的节点 batcher 非 nil（默认 settings）；`enabled: false` 逐条路径；env 键到位。
- 脏集合：净 0 零写；刷新 ≤ interval；TTL 随刷；Shutdown 排空有界。
- 一致性：并发锤击后下一轮替换收敛于 hub 真值；无双重应用/无丢失（或瞬态偏差有界并说明协议）。
- 17 的面零改动；`broadcast_batcher_test.go` 全量复跑；修复器节奏/键布局/TTL 零变化；Lua 零改动。
- 电池：五树套件 + **`-race` 三包** + 基线不回退。
- DB：不取新号，报告复用号。