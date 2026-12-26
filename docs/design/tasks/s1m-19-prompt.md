# S1M-19 第三方实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

依赖：S1M-05（proto 面全落）、06（SDK `cell_id` 回带 + `allowRedirect` 端点拨转）、14（SERVER_BUSY 拒包帧序先例）、15（`Redirect` 助手族 + `redirects_sent_total{reason}` 值空间已留 wrong_cell）、**S1M-22（presence 攒批——你的树必须以 22 落地后的 main 为基；22 未落地不派发，行号 grep 重锚）**。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录（工作目录）：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **S1M-19（Cell 配置、WRONG_CELL 与 resume 路由）**。唯一规格书（必须先通读再改代码）：

docs/design/tasks/s1m-19-cell-routing.md

背景设计（只读）：docs/design/2026-12-26-million-connection-cluster.md §3.6:387-399（全节——路由两条/不变量）、:692-696、:435-436（配置表）、:407-408/:147/:155（proto 字段——全已落）、:717（风险行）。

## 动手前先读

- `internal/session/client.go`（`handleConnect` 的 authNamespace 解析段（~:473-497）与 resume 判定段（~:514-520）——两条路由检查点的落位；`finishConnect` 的 Connected 信封构造（回带 `cell_id` 的落点）；注意 client.go 已被 14（准入票据）/15（若在途）多轮改动，先 grep 重锚；14 的拒包帧序先例（`rejectServerBusy`/`rejectServerBusyOnTransport`）
- `internal/wire/redirect.go`（`ServerBusyRedirect`（Endpoint 空）与 `SendDrainRedirect` 的形态——`WrongCellRedirect` 同形但**携带 endpoint**（`RedirectEndpoint` 非 nil 路径））+ `redirect_test.go` 的用例形态
- `internal/config/config.go`（`ClusterConfig` 的键族——`cluster.cell_id` / `cluster.cells` 的形态照 `LeaveRate`/`TakeoverTimeout` 等先例；`AuthorizerConfig` 的效果结构参考）+ `cmd/server/envconfig.go` 的键表
- `proto/messageloop/client/v2/service.proto:147/:155/:407-408`（`REDIRECT_REASON_WRONG_CELL = 2`、`string endpoint = 1`、`Connect.cell_id = 8` / `Connected.cell_id = 6`——全已落，零改动）
- `internal/metrics/metrics.go:123/:386`（`redirects_sent_total{reason}` 的 wrong_cell 值空间已留——发送点计数照 drain/server_busy 族）
- `pkg/topics/`（通配族与 `IsWildcard`——namespace glob 匹配语义的候选形态——命名空间是 ns:topic 的单段 ns，非分层频道；glob 语义由你定形并报告）
- `sdks/go/client.go` + `sdks/go/backoff.go`（06 落的 `cell_id` 回带与 `allowRedirect` 端点拨转——SDK 用例复跑）
- 既有测试：`internal/session/` 的 connect/resume 族（本地与远端分支——路由检查点在其之前）、`internal/config` 的 ClusterConfig 用例族、`cmd/server/envconfig_test.go`

## 硬性约束

- 只改规格 §2-§4 范围的文件与其测试：`internal/config/config.go` + 测试、`cmd/server/{envconfig,main}.go` + 测试、`internal/session/client.go`（两条路由检查点 + `Connected.cell_id` 回带）+ 测试、`internal/wire/redirect.go`（`WrongCellRedirect` 助手）+ 测试、`internal/metrics/metrics.go`（wrong_cell 计数点）。`go.mod` 不动；proto **零改动**；transport 不动；`pkg/` 与 `internal/runtime` 只读（路由检查点全在 session 层）。
- **14/17/18/15/22 刚落的面零改动**；排空与准入次序在前不动；本地/远端 resume 分支零改动。
- 回滚不变量：`cluster.cells` 未配置 → 两条路由检查点全部直通（与 S1M-18 合入后完全一致——断言测试钉死）。
- Validate 的两两 glob 重叠拒绝 + 本 Cell 缺席条目的**启动告警**（非拒绝——告警落位报告）。
- 不要 `git commit` / `git push`；改动留在工作树。工作树里如有别人的在途改动照「不还原、不修改、不提交」处理。
- gofmt 你改动的文件。
- 测试命令（Redis 已在 127.0.0.1:6379；**DB 不取新号——同包顺序复用**（0-15 全占，见 S1M-17 规格 §5），报告取号与理由）：

  MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/session/... ./internal/runtime/... ./pkg/redisbroker/... ./internal/config/... ./cmd/server/... ./internal/channel/... -count=1

  go test ./sdks/go/... -count=1

  加 `go build ./...` 全绿 + `golangci-lint run` 0 issues + **`-race` 复跑**（`go test ./pkg/redisbroker/ ./internal/runtime/ ./internal/session/ -race -count=1`——主 agent 的验收电池门禁）+ 基线复跑（`go test ./pkg/redisbroker/ -run '^$' -bench BenchmarkRedisBrokerPublish -benchtime=100x`、`go test ./internal/runtime/ -run '^$' -bench BenchmarkResumeRemote -benchtime=5x`——须 MESSAGELOOP_TEST_REDIS_REQUIRED=1；不得回退）。

## 完成报告（必须交回，中文）

1. 改动文件清单（含新增）
2. 测试命令与输出尾行（原文粘贴；含 -race 复跑、SDK 与基线输出行）
3. 与规格的任何偏差及理由（尤其：无条目匹配时「沿用现有的命名空间拒绝路径」的调查结论与定形（归属本 Cell vs 显式拒绝）；namespace glob 的匹配语义（`pkg/topics` 通配族 vs 独立实现）；endpoint 按连接传输取址的形态；两条检查点在 handleConnect 的确切行位（与准入/排空/resume 分支的次序对照）；`Connected.cell_id` 的落点；启动告警的位置（cmd 日志形态）；Validate 重叠检测的算法；registry Redis 继承的核查结论；DB 复用取号；既有测试复跑清单）
````

---

主 agent 验收提示（不随 PR 派发）：

- 连接路由：他 Cell→Redirect{WRONG_CELL, endpoint 按传输}+3516 帧序+计数；本 Cell/无 cells→零变化；无条目匹配的定形语义有断言与理由。
- resume 路由：回带他 Cell→Redirect；回带本 Cell/不回带/无条目→正常 resume（本地与远端分支用例复跑零变化）。
- 回滚：`cluster.cells` 空→两检查点直通（断言）。
- Validate：两两重叠拒绝；本 Cell 缺席→告警（日志断言）。
- `Connected.cell_id` 回带断言；SDK 用例复跑（06 族 + allowRedirect 拨转）。
- 电池：五树（含 channel）+ sdks/go + **`-race` 三包** + 双基线。
- DB：不取新号，报告复用号。