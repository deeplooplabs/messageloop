# S1M-03 第三方实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

本 PR 无依赖，在当前 `main`（`9d7b7fe`）上开做。注意：S1M-04 与本 PR 在 `internal/session` 上串行（04 → 03 的落序由主会话控制），按本 PR 规格完成后即停，勿顺手做 04 的内容。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **S1M-03（速赢四件：MGET 批量展开、lastApplied 会话级化、HTTP 代理连接池、auth_timeout）**。唯一规格书（必须先通读再改代码）：

docs/design/tasks/s1m-03-quick-wins.md

背景设计（只读）：docs/design/2026-12-26-million-connection-cluster.md §3.4「其他」、§3.3「鉴权路径」、§2.1 #5/#16/#18。

## 动手前先读

- `internal/runtime/cluster_user_index.go:22-48`（ExpandUserSessions）
- `internal/cluster/contracts.go`（SessionDirectory 接口区）与 `internal/cluster/sim/directory.go`
- `pkg/redisbroker/cluster_directory.go:369-380`（GetSessionLease）与目录其余实现
- `internal/runtime/node.go:60-66`（lastApplied 声明）、`:1597-1629`（onOccupancy 的去重与推进）
- `internal/session/session.go`（Session 结构、UntrackChannel、Close）
- `internal/proxy/http.go:88-110`（Transport 构造）、`internal/proxy/grpc.go:55-70`（超时选择）、`internal/proxy/proxy.go:280-300`（DefaultRPCTimeout 与配置解析）
- `internal/config/config.go`（Proxy 段）与 `cmd/server/envconfig.go:24-97`（允许清单）

## 硬性约束

- 只改规格 §2–§5 各节改动清单内的文件及其测试；不做规格「7. 非目标」之外的事。
- 工作树里可能有维护者的并行未提交改动：`git status` 可见时不还原、不修改、不提交它们。
- 不要 `git commit` / `git push`；改动留在工作树，由主会话统一处理。
- gofmt 你改动的文件。
- 测试命令（Redis 已在 127.0.0.1:6379 运行，redis:7-alpine 容器）：

  MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/runtime/... ./internal/session/... ./internal/proxy/... ./pkg/redisbroker/... ./internal/cluster/... ./internal/config/... ./cmd/server/... -race

  不要跑全仓 `go test ./...`（有并行任务在工作）。

## 完成报告（必须交回）

1. 改动文件清单（含新增）
2. 测试命令与输出尾行（原文粘贴）
3. 与规格的任何偏差及理由（尤其 §5d 的实现位置选择）
````

---

主 agent 验收提示（不随 PR 派发）：
- 全仓 `-race` + `mise run lint`；范围审查（`internal/runtime`、`internal/session`、`internal/proxy`、`pkg/redisbroker`、`internal/cluster`、`internal/config`、`cmd/server`）。
- 抽查：MGET 位置对齐语义；`occMu` 删除后无残留锁；`auth_timeout` 不影响 RPC 路径。