# PRR-07 实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

依赖：PRR-06（必须已落地并验收；串行 06 → 07）。行号以派发时的 `main` 为准，规格里的行号是早期锚，一律 grep 重锚。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录（工作目录）：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **PRR-07（历史读取模型与 Server API 结果完整性）**。唯一规格书（必须先通读再动手）：

docs/design/tasks/prr-07-history-serverapi.md

背景设计（只读，按编号查）：docs/design/2026-12-26-protocol-release-review.md 的 P0-8、P1-8、P1-13 至 P1-16、§5 草案与 §10 的 D9、D20、D14。

规格与本提示冲突时以规格为准。proto 字段形状以规格 §2 为准（含分页契约 §2.2——那是语义裁决，照办）。

## 动手前先读

- `proto/messageloop/server/v2/api.proto` 全文（当前形态：`PublishResponse` 空、`GetHistoryRequest/Response`、`GetPresenceResponse`、`SurveyResponse`、`HistoryPublication`、`DisconnectRequest`）。
- `internal/stream/broker.go`：`Broker` 接口的 `History`（:273 一带）与 `HistoryPage`（:177-186）、`HistoryGapReason` 族、`DefaultHistoryLimit`。
- `internal/stream/broker_memory.go`（环形缓冲的 `History` 实现）与 `pkg/redisbroker/history.go`（zset 升序扫描、offset 高位毫秒时间戳）。
- `internal/serverapi/api_handler.go`：`Publish`（:61-139）、`Disconnect`（:228-231）、`GetPresence`（:421-434）、`GetHistory`（:447-497）、`payloadBytes`、既有的 `status.Error` 映射。
- `internal/serverapi/scope.go`（清单三张表）与 `census_test.go`。
- `internal/survey/survey.go`（聚合结构）、`internal/runtime/node.go` 的 Survey 路径与 `cluster_commands.go` 的 survey 命令/聚合面。
- broker 接口的其他实现与替身（grep `Broker interface` 的实现方与测试替身）。

## 硬性约束

- 只改规格文件面列出的文件与测试。客户端协议（`service.proto`、`internal/session` 除只读外）、代理面、两套 SDK 一律不动。
- 分页契约照规格 §2.2：返回一律升序；since 模式 `next_since` = 最后一条 offset + 1、空页回传；latest 模式 `has_more` = 更旧方向仍有、`next_since` 不设置。
- `Publish` 的 RPC 返回语义：请求本身非法才出错；目标级失败全部进 `results`，不再因"全部失败"返回 `Internal`。
- `HasMore`/`NextSince` 不引入额外 Redis 往返。
- 生成纪律：最多 2 次 `buf generate`，proto 全改完、`buf lint` 0 之后跑第一次；不带 `--path`、不带 `--clean`。
- 不要 `git commit` / `git push`；改动留在工作树。工作树里 `docs/design/` 的在途文档照「不还原、不修改、不提交」处理。临时文件只放 `/tmp`。
- gofmt 你改动的 Go 文件。
- 测试命令（Redis 已在 127.0.0.1:6379；DB 不取新号；凡用到 Redis 的 go test 命令包在 `flock -w 3600 /tmp/messageloop-campaign.lock ` 里执行）：

  flock -w 3600 /tmp/messageloop-campaign.lock env MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/stream/... ./pkg/redisbroker/... ./internal/serverapi/... ./internal/survey/... ./internal/runtime/... ./internal/session/... -count=1
  go build ./... && go vet ./...
  (cd protocol && go build ./... && go vet ./...)
  (cd sdks/go && go build ./...)
  (cd _examples/chatroom && go build ./...)
  (cd sdks/ts && npx tsc --noEmit)
  buf lint
  golangci-lint run

## 完成报告（必须交回，中文）

1. 改动文件清单（含重新生成的产物清单与 `git diff --stat` 尾行）。
2. `buf generate` 执行次数与是否遇到 429。
3. 上面每条命令的输出尾行（原文粘贴）。
4. 对外事实变化清单（供 PRR-15 写文档）：`PublishResponse`/`GetHistoryResponse`/`GetPresenceResponse`/`SurveyResponse` 的新形状与语义（自足表述，含分页契约）、`Disconnect.code` 的合法取值、`HistoryPublication` 无 id、定向投递 Message 带 metadata 的两形态说明。
5. 与规格的任何偏差及理由（尤其：`HasMore` 在两种 broker 上的计算方式、survey asked 的集群管道形态、`TargetResult` 的错误码选用）。
6. 删除或改写的既有测试断言逐条列出（原断言、新断言、理由）。
````

---

主 agent 验收提示（不随 PR 派发）：

- 范围对照规格文件面；`service.proto`、`internal/session`、`internal/proxy` 不得有改动。
- 自跑：flock 六包 `-count=1` + `-race` 三包 + 三模块 build + tsc + `buf lint` + `mise run lint`；`buf generate` 漂移复查（额度内）。
- 抽查：部分失败的 `Publish` 逐目标结果（成功+失败混合）；`HistoryLatest` 两 broker 边界；`next_since` 的 +1 契约；census 绿；`git grep 'HistoryPublication{'` 无 id 赋值残留。
