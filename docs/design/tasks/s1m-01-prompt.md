# S1M-01 第三方实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

本 PR 无依赖，在当前 `main`（`9d7b7fe`）上开做。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **S1M-01（SDK 重连全抖动）**。唯一规格书（必须先通读再改代码）：

docs/design/tasks/s1m-01-sdk-backoff.md

背景设计（只读）：docs/design/2026-12-26-million-connection-cluster.md §3.3「SDK」与 §2.1 #4。

## 动手前先读

- `sdks/go/client.go` 的 reconnectLoop（约 2330–2400；delay 增长在 2374–2377）
- `sdks/go/options.go` 的 defaultOptions（重连参数默认值——不改）
- `sdks/ts/src/client/client.ts` 的重连延迟计算（约 940–990）
- `sdks/ts/src/client/options.ts`（重连参数默认值——不改）

## 硬性约束

- 只改规格 §3 改动清单内的文件及其测试；服务端任何文件不动。
- 工作树里可能有维护者的并行未提交改动：`git status` 可见时（本 PR 应只有 `sdks/` 与 `docs/design/tasks/`），不还原、不修改、不提交它们。
- 不要 `git commit` / `git push`；改动留在工作树，由主会话统一处理。
- gofmt 你改动的 Go 文件。
- 测试只跑规格 §4 的命令；不要跑全仓 `go test ./...`（有并行任务在工作）。

## 完成报告（必须交回）

1. 改动文件清单（含新增）
2. 测试命令与输出尾行（原文粘贴）
3. 与规格的任何偏差及理由
````

---

主 agent 验收提示（不随 PR 派发）：
- `go test ./sdks/go/... -race`；`sdks/ts` 既有测试 / 构建。
- 范围审查：diff 只含 `sdks/go/client.go`、`sdks/ts/src/client/client.ts`（或拆出的新文件）与对应测试。
- 语义抽查：上界公式、每次尝试独立取样、无默认值变更。