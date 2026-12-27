# PRR-13 实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

依赖：PRR-12（必须已落地并验收；串行链 11 → 12 → 13）。行号以派发时的 `main` 为准，一律 grep 重锚。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录（工作目录）：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **PRR-13（发布选项：exclude_self 与 idempotency_key）**。唯一规格书（必须先通读再动手）：

docs/design/tasks/prr-13-publish-options.md

背景设计（只读，按编号查）：docs/design/2026-12-26-protocol-release-review.md 的 P0-2、P2-13、§5 变更表与 §10 的 D2（选项 B）。

规格与本提示冲突时以规格为准。字段号照规格 §2（`exclude_self = 7`；`idempotency_key` 已占 6 号，本 PR 实现语义）。§3 的两条裁决照办：被排除帧视为已投递（检查点推进）；重复发布回首次 ack 的 position。

## 动手前先读

- `proto/messageloop/client/v2/service.proto`（`Publish` 当前形态与 `idempotency_key` 注释）。
- `internal/session/client.go`：`handlePublish` 族（选项解析、ack 构造、`PublishAck` 的 position 来源）。
- `internal/session/hub.go`：扇出循环与按订阅者入队、writer 回填的检查点合并入口（`grep` `checkpoint`/`delivered`——exclude_self 的检查点推进挂这里）、攒批构造。
- `internal/stream/broker.go`：发布接口的返回面（`Publish`/`PublishTransient` 签名）、`internal/stream/broker_memory.go`。
- `pkg/redisbroker/redis.go`：发布路径（`publish`/`publishTransient`）——去重键的 SET NX EX 挂发布前后；epoch 的取值面。
- `internal/session/phase_a_audit_test.go`：`TestAudit_IdempotencyKeyIgnored_PublishTwice`——断言反转重写。
- metrics 定义处（grep 既有 counter 的文件）。
- 两套 SDK：`sdks/go/client.go` 的发布选项（`WithPublishToken` 先例）、`sdks/ts` 的 publish 选项。
- 注意：PRR-02 至 12 刚改过这些包，行号大幅漂移，一律符号 grep 重锚。

## 硬性约束

- 只改规格文件面列出的文件与测试。`internal/proxy`、`internal/occupancy`、`internal/survey`、`internal/serverapi`（Server API 不参与去重与排除）、`internal/channel` 一律不动。
- 去重键 sha256(key)，不落原文；channel 已含命名空间，键不再拼租户。
- 重复判定要校验 epoch：存储值 epoch 与当前不一致视为不复用。
- 生成纪律：最多 2 次 `buf generate`，proto 全改完、`buf lint` 0 之后跑第一次；不带 `--path`、不带 `--clean`。
- 不要 `git commit` / `git push`；改动留在工作树。工作树里 `docs/design/` 与其他 PR 的已验收未提交改动照「不还原、不修改、不提交」处理。临时文件只放 `/tmp`。
- gofmt 你改动的 Go 文件。
- 测试命令（Redis 已在 127.0.0.1:6379；DB 不取新号；凡用到 Redis 的 go test 命令包在 `flock -w 3600 /tmp/messageloop-campaign.lock ` 里执行——本机 flock 不支持 `--` 分隔符；jest 不退出属已知：读摘要行后按精确 PID kill，绝不 `pkill -f`）：

  flock -w 3600 /tmp/messageloop-campaign.lock env MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/session/... ./internal/runtime/... ./internal/stream/... ./pkg/redisbroker/... -count=1
  (cd sdks/go && go build ./... && go vet ./... && go test -race ./...)
  go build ./... && go vet ./...
  (cd sdks/ts && npm run build && npx jest)
  buf lint
  golangci-lint run

## 完成报告（必须交回，中文）

1. 改动文件清单（含重新生成的产物清单与 `git diff --stat` 尾行）。
2. `buf generate` 执行次数与是否遇到 429。
3. 上面每条命令的输出尾行（原文粘贴；jest 给摘要行）。
4. 对外事实变化清单（供 PRR-15 写文档）：`exclude_self` 的投递/检查点/resume 语义、`idempotency_key` 的窗口/键/epoch/transient/memory-broker 语义、新 metric、SDK 选项名。
5. 与规格的任何偏差及理由（尤其：broker 返回面的扩展形态、Redis 键的最终形态、攒批过滤的实现、窗口过期在测试里的表达）。
6. 删除或改写的既有测试断言逐条列出（原断言、新断言、理由；`TestAudit_IdempotencyKeyIgnored_PublishTwice` 的反转必列）。
````

---

主 agent 验收提示（不随 PR 派发）：

- 范围对照规格文件面；`internal/serverapi` 零改动。
- 自跑：flock 四包 + `-race` 三包 + 双 SDK + `buf lint` + `mise run lint`；生成漂移复查（额度内）。
- 抽查：同 key 两次只入一次历史、二次 ack 带首次 position；exclude_self 下发布者不收但检查点推进（resume 不重放）；键 sha256 不落原文；audit 测试已反转。
