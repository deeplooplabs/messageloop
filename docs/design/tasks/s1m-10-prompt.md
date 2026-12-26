# S1M-10 第三方实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

依赖 S1M-09（`103200d` 已提交：claim/CAS-owner/release 三脚本、三后端、`SessionStateClaimer`/`SessionStateReleaser` 可选接口、owner 集合键、`ml:` 前缀）。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录（工作目录）：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **S1M-10（注册/订阅/注销切换、删每 ping 刷新、无 TTL 租约、resume_window）**。唯一规格书（必须先通读再改代码）：

docs/design/tasks/s1m-10-node-scoped-cutover.md

背景设计（只读）：docs/design/2026-12-26-million-connection-cluster.md §3.2 生命周期（146-197 行，逐段：注册/订阅变化/刷新/接管/注销/detached 保留期）、§2.1 #1/#4、§7 单元行（730）。

## 动手前先读

- `internal/runtime/cluster_state.go`：`syncClusterSessionState`（214-280）、`compareAndSwapSessionState` 包装（282-299）、`deleteClusterSessionState`（301-342）、`clusterSessionLease`（351-372）
- `internal/runtime/node.go`：`AddClient`（486-500）、saga 的 `cluster.session` 步（560-585）、`sessionLeaseTTL`（945-969）、`heartbeatIdleAndPing`（971+）
- `internal/session/client.go`：`handlePing`/`handlePong`/`throttledClusterRefresh`/`disconnectFenced`（1483-1545）、`refreshPresence`（1922-1956）、connect 路径的 `SyncClusterSessionState` 调用（615-630）
- `internal/session/session.go`：`SessionState`/`SessionDetached`（22-31）、状态转移（200-290）、`lastClusterSyncNano`（grep 定位）
- `internal/session/heartbeat.go`（会话心跳循环——detached 计时挂点的候选）、`internal/session/runtime.go:143`（SessionRuntime 接口）
- `internal/runtime/session_runtime.go:120-130`（`SyncClusterSessionState`/`RemoveSession` 薄包装）
- `internal/cluster/contracts.go`（`SessionStateClaimer` :151 / `SessionStateReleaser` :165——09 新增）与 `pkg/redisbroker/cluster_scripts_test.go`（脚本级谓词矩阵——10 是调用方语义）
- `internal/config/config.go`：`ClusterConfig`（50-79）与 Validate 的 cluster 段；`cmd/server/envconfig.go` 允许清单
- 上述文件涉及的全部既有测试

## 硬性约束

- 只改规格 §2–§7 范围的文件与其测试：`internal/runtime/cluster_state.go`、`node.go`、`session_runtime.go`、`internal/session/client.go`、`session.go`、`runtime.go`、`heartbeat.go`、`internal/config/config.go`、`cmd/server/envconfig.go` + 测试文件。规格 §8 非目标之外一件不做（尤其：不动 `pkg/redisbroker` 的脚本与实现——09 已就位；不动 `sdks/`、`internal/wire/`、`internal/proxy/`、`cmd/loadgen`）。
- 既有测试的改动仅限规格 §7 列出的机械/语义等价适配面（throttledClusterRefresh/refreshPresence 相关、`ExpiresAt` 构造、phase_a 的「租约终结门」表述、sessionLeaseTTL 引用）；**断言属性（epoch 单调、owner-exact、语义门）不改变**。
- 工作树里 `docs/design/README.md` 一行与 `docs/design/2026-12-26-protocol-release-review.md` 是别人的在途改动——不还原、不修改、不提交。
- 不要 `git commit` / `git push`；改动留在工作树。
- gofmt 你改动的文件。
- 测试命令（Redis 已在 127.0.0.1:6379；新测试 DB 避开 11-15）：

  MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/cluster/... ./pkg/redisbroker/... ./internal/runtime/... ./internal/session/... ./internal/config/... ./cmd/server/... -count=1

  加 `go build ./...` 全绿 + `golangci-lint run` 0 issues + 基线复跑（`go test ./internal/runtime/ -run '^$' -bench BenchmarkResumeRemote -benchtime=5x`、`go test ./pkg/redisbroker/ -run '^$' -bench BenchmarkRedisBrokerPublish -benchtime=100x`——须 MESSAGELOOP_TEST_REDIS_REQUIRED=1）。

## 完成报告（必须交回，中文）

1. 改动文件清单（含新增）
2. 测试命令与输出尾行（原文粘贴；含基线复跑输出行）
3. 与规格的任何偏差及理由（尤其：resume_window 计时挂点的裁决与实现；0 值语义；去前置 GET 的回退形态；SyncClusterSessionState 保留面；presence interim 的测试影响）
````

---

主 agent 验收提示（不随 PR 派发）：
- 三条切换的调用方语义：claim 1 往返（owner 集合 + 用户索引随脚本）；刷新 no-GET 直 CAS + 回退 GET 定因；release 1 往返（集合 SREM）。
- ping/pong 后零集群写（throttledClusterRefresh/refreshPresence 彻底删除；`client.go:622` connect 路径保留）。
- `ExpiresAt` 字段全仓清零；`sessionLeaseTTL` 删除；CAS 实参传 0。
- resume_window 计时挂点裁决 + 到期注销路径（release + hub 摘除）+ 窗内 resume/接管回归。
- 既有测试断言属性未变（epoch 单调 / owner-exact）；基线不回退。
- `pkg/redisbroker` 零 diff 复核。