# PRR-14 实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

依赖：PRR-13（必须已落地并验收；串行链 12 → 13 → 14）。行号以派发时的 `main` 为准，一律 grep 重锚。本 PR 不改服务端、不改 proto。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录（工作目录）：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **PRR-14（SDK 补齐）**。唯一规格书（必须先通读再动手）：

docs/design/tasks/prr-14-sdk-parity.md

背景设计（只读，按编号查）：docs/design/2026-12-26-protocol-release-review.md 的 P2-11（五点）与 P1-19 的去重键结论。

规格与本提示冲突时以规格为准。

## 动手前先读

- `sdks/go/client.go`：`WithPublishToken`（TS 要对齐的面）、connect/`Connected` 处理点（`resumed` 丢弃处）、分发入口（去重挂点）、`Redirect` 消费路径（自动重连段，保持不动）。
- `sdks/go/options.go`（选项风格）、`sdks/go/disconnect.go`（`DisconnectError` 形态）。
- `sdks/ts/src/client/client.ts`：`publish` 签名与选项、分发面（`error` 信封分支、WS `CloseEvent` 路径）、`connected` 事件。
- `sdks/ts/src/client/options.ts`、`sdks/ts/src/message/converters.ts`。
- 两套 SDK 的既有测试（token/resumed/disconnect 断言风格）。
- 注意：PRR-08/09/10/11/12/13 刚改过 SDK 的类型面（`MessageBatch`、`presenceSnapshot`、`publishTime`、`clientInfo`、枚举、subrefresh 形状、发布选项），行号大幅漂移，一律符号 grep 重锚。

## 硬性约束

- 只改 `sdks/go/**`、`sdks/ts/src/**` 与两套 SDK 的测试/README。`internal/`、`pkg/`、`proto/`、`protocol/`、`_examples/` 一律不动（`git diff` 验收抽查）。
- 去重默认关闭；键 `(stream_epoch, channel, offset)`；transient 不去重；进程内、不跨重连持久化。
- `DISCONNECT_ERROR` 解析只是把既有形态汇合到 `DisconnectError`，不引入新的错误类型。
- 不需要 `buf generate`。
- 不要 `git commit` / `git push`；改动留在工作树。工作树里其他 PR 的已验收未提交改动照「不还原、不修改、不提交」处理。临时文件只放 `/tmp`。
- gofmt 你改动的 Go 文件。
- 测试命令（jest 不退出属已知：读摘要行后按精确 PID kill，绝不 `pkill -f`）：

  (cd sdks/go && go build ./... && go vet ./... && go test -race ./...)
  (cd sdks/ts && npm run build && npx tsc --noEmit && npx jest)
  go build ./...
  golangci-lint run

## 完成报告（必须交回，中文）

1. 改动文件清单（`git diff --stat -- sdks` 尾行）。
2. 上面每条命令的输出尾行（原文粘贴；jest 给摘要行）。
3. 对外事实变化清单（供 PRR-15 写文档）：TS 的 token 选项名、Go 的 `Resumed` 透出面、`DISCONNECT_ERROR` 汇合语义、两套 SDK 去重选项的名称与语义（自足表述）。
4. 与规格的任何偏差及理由（尤其：去重集合的实现形态与边界、README 的措辞）。
5. 删除或改写的既有测试断言逐条列出（原断言、新断言、理由）。
````

---

主 agent 验收提示（不随 PR 派发）：

- `git diff --stat` 里除 `sdks/` 外零改动。
- 自跑：双 SDK 全套（Go `-race`、TS build+tsc+jest 摘要）+ 根 build + `mise run lint`。
- 抽查：token 进 `Publish.token`；`DISCONNECT_ERROR` 信封与 WS 关闭帧产出同型 `DisconnectError`；去重开/关两态与 transient 豁免；`resumed` 真/假透出。
