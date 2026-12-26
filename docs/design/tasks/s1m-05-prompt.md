# S1M-05 第三方实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

本 PR 无依赖，在当前 `main`（`9d7b7fe`）上开做。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **S1M-05（协议先行：Redirect / PresenceBatch / cell_id / 断连码 3515・3516）**。唯一规格书（必须先通读再改代码）：

docs/design/tasks/s1m-05-protocol.md

背景设计（只读）：docs/design/2026-12-26-million-connection-cluster.md §3.7、§3.6、§3.4。

## 动手前先读

- `proto/messageloop/client/v2/service.proto` 全文（重点 37–62 `OutboundMessage` oneof、63–96 `Connect` / `Connected` / `Subscription`，以及既有 `RecoverState` 枚举的命名风格）
- `proto/messageloop/shared/v2/errors.proto`（`Error.code` 注释风格——只读参考）
- `internal/wire/disconnect.go` 全文（既有 351x 常量与注释风格）
- `internal/runtime/aliases_local.go` 的 Disconnect 别名区（约 29 附近）
- `sdks/go/disconnect.go`、`sdks/ts/src/client/disconnect.ts`（SDK 码表与 Terminal 列表）
- `docs/protocol.md` 的 Disconnect Codes 表（约 536–560）
- `buf.gen.yaml` 与 `mise.toml`（generate-protocol 任务）

## 硬性约束

- 只改规格 §2、§3 的文件；生成物（`protocol/genproto/**`、`sdks/ts/src/proto/**`）随 `mise run generate-protocol` 正常包含；`sdks/ts/dist/**` 不动。
- 不加 caps 协商；不加任何服务端发送点（§4「明确不做」逐条遵守）。
- 工作树里可能有维护者的并行未提交改动：`git status` 可见时不还原、不修改、不提交它们。
- 不要 `git commit` / `git push`；改动留在工作树，由主会话统一处理。
- gofmt 你改动的手写 Go 文件（生成物不格式化）。
- 测试与验证命令（按需全跑）：

  mise run generate-protocol
  go build ./...
  go test -run TestErrorCodes ./
  （sdks/ts：package.json 既有 build/test 脚本；无则 npx tsc --noEmit）

  不要跑全仓 `go test ./...`（有并行任务在工作）。

## 完成报告（必须交回）

1. 改动文件清单（含生成物，区分手写与生成）
2. 生成 / 构建 / 测试命令与输出尾行（原文粘贴）
3. 与规格的任何偏差及理由
4. 字段号审计结论（20/21 无冲突的复核方式）
````

---

主 agent 验收提示（不随 PR 派发）：
- 复核字段号与枚举前缀；`go build ./...` + error codes 测试；`sdks/ts` 构建。
- 范围审查：proto、genproto、wire、aliases、两个 SDK 的码表文件、docs/protocol.md。
- 确认零行为变化：无任何服务端发送点 diff。