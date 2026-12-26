# S1M-04 第三方实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

依赖 S1M-03（`internal/session` 的串行前序）——已在当前工作树落地（未提交）；在现有工作树状态上开做。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **S1M-04（Hub 会话索引分片、idle tick、入站 context、DrainAll 池、启动预检）**。唯一规格书（必须先通读再改代码）：

docs/design/tasks/s1m-04-hub-connection-plane.md

背景设计（只读）：docs/design/2026-12-26-million-connection-cluster.md §3.5「连接面」、§2.1 #12/#13/#17。

## 动手前先读

- `internal/session/hub.go` 全文（重点：`Hub` 结构 64-83、`Add` 350-366、`RemoveSessionIfMatches` 约 732-750、`LookupSession` 897-903、`SessionsByUser` 905-933、`DrainAll` 935-953、`PrepareSessionUser` 约 999-1054；注意 S1M-03 已在 `session.go` 落地 occupancyGen——不要动它）
- `internal/session/heartbeat.go` 的 heartbeatLoop（约 94-165：idleTicker 与 idle 检测）
- `internal/session/operation.go`（beginOperation 56-96 与 operationScope）
- `internal/config/config.go` 的 Limits 段（222-229）与 `cmd/server/envconfig.go`（24-97）
- `cmd/server/main.go` / `cmd/server/runtime.go`（启动路径；OnStart 接线处）
- 上述文件的既有测试

## 硬性约束

- 只改规格 §2–§6 的文件及其测试；不做 §8 非目标之外的事（尤其：不动 S1M-03 的 occupancyGen 逻辑、不做 S1M-17 的非阻塞扇出）。
- 工作树里有并行任务的在途改动（`internal/runtime`、`pkg/redisbroker`、`internal/proxy`、`sdks/` 等）：不还原、不修改、不提交它们。
- 不要 `git commit` / `git push`；改动留在工作树，由主会话统一处理。
- gofmt 你改动的文件。
- 测试命令（Redis 已在 127.0.0.1:6379）：

  MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/session/... ./internal/config/... ./cmd/server/... -race

  不要跑全仓 `go test ./...`（有并行任务在工作）。
- 既有测试的改动仅限"引用内部结构的最小适配"；operation/fence 相关测试**不改动**（行为门禁）。

## 完成报告（必须交回）

1. 改动文件清单（含新增）
2. 测试命令与输出尾行（原文粘贴）
3. 与规格的任何偏差及理由（尤其 §2a 的 `h.mu` 去留裁决、§6 的实现位置）
````

---

主 agent 验收提示（不随 PR 派发）：
- 全套件（session/config/cmd）+ race；`h.mu` 裁决复核；锁序无死锁（并发用例）。
- AllocsPerRun 断言存在与否；DrainAll 池化语义；fd 预检三分支。