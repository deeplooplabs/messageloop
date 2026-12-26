# S1M-06 第三方实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

依赖 S1M-01（全抖动）与 S1M-05（协议臂）——两者已在当前工作树落地（未提交）；在现有工作树状态上开做。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **S1M-06（SDK：Redirect 处理、retry_after、allowRedirect、cell_id 回带）**。唯一规格书（必须先通读再改代码）：

docs/design/tasks/s1m-06-sdk-redirect.md

背景设计（只读）：docs/design/2026-12-26-million-connection-cluster.md §3.3「SDK」、§3.6「路由」、§3.7。

## 动手前先读

- `sdks/go/backoff.go`（S1M-01 的 jitteredDelay——延迟合成的基底）
- `sdks/go/client.go` 的重连区（reconnectLoop / reconnect / dialTransport）与 Connect 消息构造、Connected 处理区
- `sdks/go/options.go`（默认值与选项风格）
- `sdks/ts/src/client/client.ts` 的同构区（attemptReconnect / dial / Connect 构造）
- `sdks/ts/src/client/options.ts`
- `proto/messageloop/client/v2/service.proto` 的 Redirect / RedirectReason / cell_id 定义（S1M-05 已落地）
- 两个 SDK 的测试目录（既有测试风格；重连相关用例不许改坏）

## 硬性约束

- 只改规格 §3 改动清单内的文件及其测试；服务端、proto、协议文档零改动。
- 工作树里有并行任务的在途改动（`internal/`、`pkg/redisbroker/`、`docs/design/` 等）：不还原、不修改、不提交它们；验收 diff 以本 PR 的 5 个文件为准。
- 不要 `git commit` / `git push`；改动留在工作树，由主会话统一处理。
- gofmt 你改动的 Go 文件。
- 测试命令：`cd sdks/go && go test ./...`；`cd sdks/ts && npm test`。不要跑全仓 `go test ./...`（有并行任务在工作）。
- 「无 Redirect 时行为与现状完全一致」是硬门禁：既有重连用例不改动且全绿。

## 完成报告（必须交回）

1. 改动文件清单（含新增）
2. 测试命令与输出尾行（原文粘贴）
3. 与规格的任何偏差及理由
````

---

主 agent 验收提示（不随 PR 派发）：
- 全套件（sdks/go + sdks/ts）；范围审查（只 `sdks/`）。
- 抽查：`max(jitter, retry_after)` 合成、拨 endpoint 后恢复原地址、cell_id 只回带不解释。
- 行为不变门禁：diff 中不出现服务端与 proto。