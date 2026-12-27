# PRR-02 实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

依赖：PRR-01（必须已落地并验收）。基线以派发时的 `main` 为准，规格里的行号按 PRR-01 之后的树 grep 重锚——PRR-01 不改本 PR 的三个文件，行号应仍然有效，有偏移以符号名为准。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录（工作目录）：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **PRR-02（会话层错误契约收口）**。唯一规格书（必须先通读再动手）：

docs/design/tasks/prr-02-session-error-contract.md

背景设计（只读，按编号查）：docs/design/2026-12-26-protocol-release-review.md 的 P0-4、P0-7、P1-10、P1-11（D17 部分）、P1-12、P2-9 与 §10 的 D4、D8、D16、D17、D19。

本 PR 不改 proto、不改线格式、不改两套 SDK、不动传输层与 `internal/proxy`。规格与本提示冲突时以规格为准。

## 动手前先读

- `internal/session/client.go`：`:304-319`（非断连兜底，软错误帧后返回错误的既有次序）、`:323-328`（connect 前的帧）、`:362-367`（未知/空信封）、`:557-577`（鉴权失败路径与 `originalSessionID`）、`:640-652` 与 `:765-776`（session ID 的忽略与采纳分支）、`:993-1010`（metadata.channel 先例）、`:1155-1231`（订阅校验的软错误形态与 ACL 拒绝）、`:1515-1525`（发布 ACL 拒绝）、`:1895-1960`（survey 请求路径与 worker 调用点）、`:1972-2022`（worker 与 `sendSurveyTopError`）、`:2030-2050`（SurveyReply 的 error 清除）、`:2160-2195`（presence query 拒绝）。
- `internal/runtime/recover.go:605-618`（recover_complete.error）。
- `internal/serverapi/api_handler.go`：`:150-185`（survey 的计数与执行）、`:395-410`（presence）、`:468-490`（history）、`:531-537`（payloadBytes）、既有的 `status.Error` 映射（PermissionDenied 等，保持不动）。
- `sdks/go/client.go:2405-2440` 与 `sdks/ts/src/client/client.ts:765-780`（只读：SDK 先按信封 ID 匹配，证明无需改 SDK）。
- `internal/session/p1_fixes_test.go`（P1-2 族测试，确认不受采纳分支删除影响）。
- 既有测试：survey worker 族、connect/pre-connect 断连族、serverapi handler 族——改动点的断言都在这里。

## 硬性约束

- 只改规格 §2 列出的三个文件与它们的测试。`internal/proxy`、传输层、proto、产物、SDK、`docs/**` 一律不动。
- 错误原文一条都不再上线：改完自查 `git diff` 里新增的 `Message:` 字段无一处拼接 `err.Error()`/`%v`。
- 新日志用项目既有的 `log.WarnContext`（`internal/log`），带足上下文（session/channel/request id 按现场酌情）。
- 行为语义以规格为准；规格没写的按「错误帧可关联、原文只进日志、连接不断除非规格明说」判断，并在完成报告里说明。
- 不要 `git commit` / `git push`；改动留在工作树。工作树里 `docs/design/` 与 proto 相关的在途改动照「不还原、不修改、不提交」处理。临时文件只放 `/tmp`。
- 并行提示：另有 PR 在 `pkg/topics`、`internal/channel`、`internal/config`、`internal/runtime/node.go` 与部分 runtime 测试上工作，与你的文件面不相交但共享 `internal/runtime` 包。构建或测试报的编译错误若位于你的文件面之外，等待 30 秒重试（最多两次），仍失败才写进报告。
- gofmt 你改动的文件。
- 测试命令（Redis 已在 127.0.0.1:6379；**DB 不取新号——同包顺序复用，每测 FlushDB，无 t.Parallel**；凡用到 Redis 的 go test 包在 `flock -w 3600 /tmp/messageloop-campaign.lock -- ` 里执行）：

  MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/session/... ./internal/runtime/... ./internal/serverapi/... -count=1
  go build ./... && go vet ./...
  (cd sdks/go && go build ./...)
  golangci-lint run

  不需要跑全量 `go test ./...`、jest 或 `buf generate`，验收由主 agent 负责。

## 完成报告（必须交回，中文）

1. 改动文件清单（含新增测试）。
2. 上面每条命令的输出尾行（原文粘贴）。
3. 对外事实变化清单（供 PRR-15 写文档）：逐条列出本 PR 改变的客户端可见行为，措辞自足（不依赖读规格也能看懂）。
4. 与规格的任何偏差及理由（尤其：固定文案的最终措辞、补日志的位置、采纳分支删除后 connect 路径的行为核对、pre-connect 错误帧在四传输上的次序确认）。
5. 删除或改写的既有测试断言逐条列出（原断言、新断言、理由）。
````

---

主 agent 验收提示（不随 PR 派发）：

- 范围只有三个文件加测试；`git diff --stat` 之外的改动逐个问清楚。
- 自跑：三包 `-count=1`（持锁）+ `-race` 三包 + `go build ./...` + `sdks/go` build + `mise run lint`。
- 抽查：`client.go` 新增错误构造无 `err.Error()` 拼接；worker 帧回显（四形态测试都在）；采纳分支删除后 resume 匹配仍走 `AdoptIdentity`/takeover；pre-connect 3501 断言更新；`TestWellKnownErrorCodeTable` 仍绿（本 PR 不加码）。
