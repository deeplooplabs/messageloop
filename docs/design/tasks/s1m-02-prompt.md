# S1M-02 第三方实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

本 PR 无依赖，在当前 `main`（`9d7b7fe`）上开做。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **S1M-02（发布去 first_retained）**。唯一规格书（必须先通读再改代码）：

docs/design/tasks/s1m-02-first-retained.md

背景设计（只读）：docs/design/2026-12-26-million-connection-cluster.md §3.4「发布」与 §2.1 #8。

## 动手前先读

- `pkg/redisbroker/redis.go:336-377`（publishScript）、`462-563`（publish 路径与 updateFirstRetained 调用）、`565-594`（updateFirstRetained 本体）
- `pkg/redisbroker/history.go:22-110`（FirstRetained 的读取、回退与 gap 分类）
- `pkg/redisbroker/` 下引用 retained / FirstRetained 的测试（grep 定位）

## 硬性约束

- 只改规格 §4 改动清单内的文件及其测试；不动 Lua 脚本、不动键前缀常量。
- 工作树里可能有维护者的并行未提交改动：`git status` 可见时不还原、不修改、不提交它们。
- 不要 `git commit` / `git push`；改动留在工作树，由主会话统一处理。
- gofmt 你改动的文件。
- 测试命令（Redis 已在 127.0.0.1:6379 运行，redis:7-alpine 容器）：

  MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./pkg/redisbroker/... -race

  不要跑全仓 `go test ./...`（有并行任务在工作）。

## 完成报告（必须交回）

1. 改动文件清单（含新增）
2. 测试命令与输出尾行（原文粘贴）
3. 与规格的任何偏差及理由
````

---

主 agent 验收提示（不随 PR 派发）：
- `MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./pkg/redisbroker/... ./internal/runtime/... -race`。
- 范围审查：diff 只含 `pkg/redisbroker/`（+ 文档引用同步）。
- 语义抽查：publish 单往返；gap 分类测试对齐 §3 论证。