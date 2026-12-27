# PRR-12 实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

依赖：PRR-11（必须已落地并验收；串行链 10 → 11 → 12）。行号以派发时的 `main` 为准，一律 grep 重锚。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录（工作目录）：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **PRR-12（SubRefresh 重定形状）**。唯一规格书（必须先通读再动手）：

docs/design/tasks/prr-12-subrefresh.md

背景设计（只读，按编号查）：docs/design/2026-12-26-protocol-release-review.md 的 P1-6 与 §10 的 D13（选项 A）。

规格与本提示冲突时以规格为准。proto 形状照规格 §2。§3 的三分结果（允许/拒绝吊销/故障不吊销）是语义裁决，照办。

## 动手前先读

- `proto/messageloop/client/v2/service.proto`（`SubRefresh`/`SubRefreshAck` 当前形态）。
- `internal/session/client.go`：subrefresh 处理（grep `SubRefresh`）——现有的吊销路径、SubscribeAcl 调用点（token 从哪来）、PRR-08 的退订函数面（吊销要复用它）、PRR-11 的 `unsubscribed{ACL_REVOKED}` 发出点。
- `internal/session/namespace.go`（precheck 对 subrefresh 的覆盖）。
- `internal/session/subrefresh_test.go`（既有断言——PRR-08/11 之后已改过，重锚）。
- 两套 SDK：`sdks/go/client.go` 的 `SubRefresh` API、`sdks/ts/src/client/client.ts` 与 converters。
- 注意：PRR-02 至 11 刚改过这些包，行号大幅漂移，一律符号 grep 重锚。

## 硬性约束

- 只改规格文件面列出的文件与测试。`internal/proxy`、`internal/runtime`（除编译面）、`internal/serverapi`、`internal/occupancy` 一律不动。
- 后端故障不吊销（保持订阅 + `PROXY_ERROR` 固定文案帧 + `metadata.channel`，原文进日志）；只有代理明确拒绝才吊销，且吊销复用 PRR-08 的退订路径（含通知与钩子），不另写一套。
- 入参校验四类（空/通配/越权/未持有）全部软错误带 `metadata.channel`；请求总被 ack。
- 生成纪律：最多 2 次 `buf generate`，proto 全改完、`buf lint` 0 之后跑第一次；不带 `--path`、不带 `--clean`。
- 不要 `git commit` / `git push`；改动留在工作树。工作树里 `docs/design/` 与其他 PR 的已验收未提交改动照「不还原、不修改、不提交」处理。临时文件只放 `/tmp`。
- gofmt 你改动的 Go 文件。
- 测试命令（Redis 已在 127.0.0.1:6379；DB 不取新号；凡用到 Redis 的 go test 命令包在 `flock -w 3600 /tmp/messageloop-campaign.lock ` 里执行；jest 不退出属已知：读摘要行后按精确 PID kill，绝不 `pkill -f`）：

  flock -w 3600 /tmp/messageloop-campaign.lock env MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/session/... ./internal/runtime/... -count=1
  (cd sdks/go && go build ./... && go vet ./... && go test -race ./...)
  go build ./... && go vet ./...
  (cd sdks/ts && npm run build && npx jest)
  buf lint
  golangci-lint run

## 完成报告（必须交回，中文）

1. 改动文件清单（含重新生成的产物清单与 `git diff --stat` 尾行）。
2. `buf generate` 执行次数与是否遇到 429。
3. 上面每条命令的输出尾行（原文粘贴；jest 给摘要行）。
4. 对外事实变化清单（供 PRR-15 写文档）：新形状、三分结果的语义（自足表述）、与 `unsubscribed{ACL_REVOKED}` 通知的关系、四类入参拒绝。
5. 与规格的任何偏差及理由（尤其：吊销复用的函数面、SDK API 的最终签名、token 透传到 SubscribeAcl 的路径）。
6. 删除或改写的既有测试断言逐条列出（原断言、新断言、理由）。
````

---

主 agent 验收提示（不随 PR 派发）：

- 范围对照规格文件面；`internal/proxy`、`internal/serverapi` 零改动。
- 自跑：flock 两包 + `-race` 三包 + 双 SDK + `buf lint` + `mise run lint`；生成漂移复查（额度内）。
- 抽查：新 token 到达 SubscribeAcl；故障路径订阅仍在且发 `PROXY_ERROR`；拒绝路径 `revoked` + 通知 + 钩子；旧 `channels` 字段已 reserved。
