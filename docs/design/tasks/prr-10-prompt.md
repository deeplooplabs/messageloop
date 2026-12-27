# PRR-10 实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

依赖：PRR-09（必须已落地并验收；串行链 08 → 09 → 10）。行号以派发时的 `main` 为准，一律 grep 重锚。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录（工作目录）：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **PRR-10（消息的发布者身份与发布时间）**。唯一规格书（必须先通读再动手）：

docs/design/tasks/prr-10-publisher-identity.md

背景设计（只读，按编号查）：docs/design/2026-12-26-protocol-release-review.md 的 P1-9、P1-26、§5 变更表与 §10 的 D15、D23。

规格与本提示冲突时以规格为准。字段号照规格 §2（源自 §5 变更表：`publish_time = 7`、`client_info = 8`）。

## 动手前先读

- `proto/messageloop/client/v2/service.proto`（`Message` 当前形态）。
- `internal/session/client.go`：`handlePublish` 族（发布路径、transient 分支）、会话身份的取值面（鉴权 user、`Connect.client_id`、会话 ID）。
- `internal/session/hub.go`：扇出时客户端 `Message` 的拼装（`Message.id` 的 `<channel>-<offset>` 拼装处即锚点）、攒批构造。
- `internal/stream/broker.go`：`Publication` 结构（`Time` 字段已有）、序列化边界；`internal/stream/broker_memory.go`。
- `pkg/redisbroker`：流存储的 Publication 编解码（新字段随编码面扩展）、fanout 序列化。
- `internal/runtime/recover.go`：回放时客户端 `Message` 的拼装（`replay=true` 盖章处）。
- `internal/serverapi/api_handler.go`：Server API 发布路径（PRR-07 刚加了 `TargetResult`，身份留空、时间盖章）。
- 两套 SDK：`sdks/go` 的 `Message` 类型面（`ConnectedAt` 等时间字段风格先例）、`sdks/ts/src/message/converters.ts`。
- 注意：PRR-02/05/06/07/08/09 刚改过这些包，行号大幅漂移，一律符号 grep 重锚。

## 硬性约束

- 只改规格文件面列出的文件与测试。`internal/proxy`、`internal/occupancy`、`internal/survey`、`internal/channel` 一律不动。
- `client_info` 只由服务端填写；Server API 发布留空；不做旧历史回填；`metadata` 语义不动。
- 回放消息的 `publish_time` 必须是存储的原始时间（P1-9 的核心断言）。
- Redis 序列化新字段按 protobuf 缺省读旧记录（无双读、无迁移）。
- 生成纪律：最多 2 次 `buf generate`，proto 全改完、`buf lint` 0 之后跑第一次；不带 `--path`、不带 `--clean`。
- 不要 `git commit` / `git push`；改动留在工作树。工作树里 `docs/design/` 与其他 PR 的已验收未提交改动照「不还原、不修改、不提交」处理。临时文件只放 `/tmp`。
- gofmt 你改动的 Go 文件。
- 测试命令（Redis 已在 127.0.0.1:6379；DB 不取新号；凡用到 Redis 的 go test 命令包在 `flock -w 3600 /tmp/messageloop-campaign.lock ` 里执行；jest 不退出属已知：读摘要行后按精确 PID kill，绝不 `pkill -f`）：

  flock -w 3600 /tmp/messageloop-campaign.lock env MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/session/... ./internal/runtime/... ./internal/stream/... ./pkg/redisbroker/... ./internal/serverapi/... -count=1
  (cd sdks/go && go build ./... && go vet ./... && go test -race ./...)
  (cd _examples/chatroom && go build ./...)
  go build ./... && go vet ./...
  (cd sdks/ts && npm run build && npx jest)
  buf lint
  golangci-lint run

## 完成报告（必须交回，中文）

1. 改动文件清单（含重新生成的产物清单与 `git diff --stat` 尾行）。
2. `buf generate` 执行次数与是否遇到 429。
3. 上面每条命令的输出尾行（原文粘贴；jest 给摘要行）。
4. 对外事实变化清单（供 PRR-15 写文档）：两字段的语义与各路径取值（客户端发布 / Server API / 定向投递 / transient / 回放）、与信封 `time` 的区别、Redis 存储形态变化。
5. 与规格的任何偏差及理由（尤其：`Publication` 结构的扩展形态、Redis 编解码的扩展点、SDK 时间字段的类型选择）。
6. 删除或改写的既有测试断言逐条列出（原断言、新断言、理由）。
````

---

主 agent 验收提示（不随 PR 派发）：

- 范围对照规格文件面；`internal/proxy`、`internal/occupancy` 零改动。
- 自跑：flock 五包 + `-race` 三包 + 双 SDK + `buf lint` + `mise run lint`；生成漂移复查（额度内）。
- 抽查：客户端消息两字段非零且等于会话身份；Server API 消息 `client_info` 为空、`publish_time` 非零；回放 `publish_time`=存储时间；攒批逐条身份；`Message` 的 1-6 号字段无改动。
