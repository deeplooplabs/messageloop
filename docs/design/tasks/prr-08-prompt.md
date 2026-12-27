# PRR-08 实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

依赖：PRR-07（必须已落地并验收；串行）。行号以派发时的 `main` 为准，一律 grep 重锚。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录（工作目录）：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **PRR-08（死字段清理、caps 删除、频道列表化退订与跨包去重）**。唯一规格书（必须先通读再动手）：

docs/design/tasks/prr-08-dead-fields-renames.md

背景设计（只读，按编号查）：docs/design/2026-12-26-protocol-release-review.md 的 P0-3、P1-3（清单）、P1-4、P2-1、P2-2、P2-3、§5 变更表与 §10 的 D21、D3。

规格与本提示冲突时以规格为准。字段号照规格 §2 的表（源自 §5 变更表）。

## 动手前先读

- 五个 proto 全文（当前形态含 PRR-01 英文注释与 PRR-06/07 的改动）。
- `internal/session/client.go`：`finishConnect`（caps 回显与 `Connected.subscriptions` 回填处，grep `AcceptedCaps`、`Subscriptions:`）、`handleUnsubscribe`、`handleSubscribe` 的 ack 构造、`handleRpc` 的 reply 构造（grep `RpcReply`、`RequestId`）。
- `internal/session/namespace.go`（入站 `time` 的原样拷贝点）、`internal/session/hub.go`（订阅记录的 ephemeral 真值、`Publication`/攒批构造点）、`internal/session/dispatch_precheck_test.go`（入站信封清单）。
- `internal/session` 里 `PresenceSnapshot`/`PresenceEvent` 的构造（`PresenceInfo` 下沉后的引用面）。
- Go SDK：`sdks/go/client.go`（订阅覆盖点、`Unsubscribe` API、`survey_reply` legacy echo 注释、`Caps` grep）、`sdks/go/example/proxyserver/main.go`（UserInfo 回填）。
- TS SDK：`sdks/ts/src/message/converters.ts`（`presence` 键、`Publication` 类型）、`sdks/ts/src/client/client.ts`（unsubscribe 载荷、分发面）。
- `_examples/chatroom`：goclient / e2e / web 的 unsubscribe 调用。
- 两套 SDK 的既有测试（断言旧字段/旧形状的用例清单）。

## 硬性约束

- 只改规格文件面列出的文件与测试。`internal/stream`、`pkg/redisbroker`、`internal/proxy`、`internal/serverapi`（除 `PresenceInfo` 引用的编译面）一律不动。
- 删除项一律 `reserved`（字段号与名字），这是 protobuf 卫生不是兼容层；不写任何迁移或双读。
- `Publish.idempotency_key`、`PresenceInfo.data`、`Message.publish_time/client_info`、`Subscription.rewind/since_time` 不动——分别是 PRR-13/09/10/11 的面。
- `server.v2.Publication` 不改名；`client.v2.Publication` 改名 `MessageBatch`。
- 退订的部分失败：逐频道顶层 `error` 带 `metadata.channel`（PRR-02 键表）；成功的频道进 ack 的 `channels`。
- 生成纪律：最多 2 次 `buf generate`，proto 全改完、`buf lint` 0 之后跑第一次；不带 `--path`、不带 `--clean`。
- 不要 `git commit` / `git push`；改动留在工作树。工作树里 `docs/design/` 与其他 PR 的已验收未提交改动照「不还原、不修改、不提交」处理。临时文件只放 `/tmp`。
- gofmt 你改动的 Go 文件。
- 测试命令（Redis 已在 127.0.0.1:6379；DB 不取新号；凡用到 Redis 的 go test 命令包在 `flock -w 3600 /tmp/messageloop-campaign.lock ` 里执行；jest 不退出属已知：读摘要行后按精确 PID kill，绝不 `pkill -f`）：

  flock -w 3600 /tmp/messageloop-campaign.lock env MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/session/... ./internal/runtime/... ./internal/serverapi/... ./internal/occupancy/... -count=1
  (cd sdks/go && go build ./... && go vet ./... && go test -race ./...)
  (cd _examples/chatroom && go build ./...)
  go build ./... && go vet ./...
  (cd protocol && go build ./... && go vet ./...)
  (cd protocol/proxyserver && go test -race ./...)
  (cd sdks/ts && npm run build && npx jest)
  buf lint
  golangci-lint run

## 完成报告（必须交回，中文）

1. 改动文件清单（含重新生成的产物清单与 `git diff --stat` 尾行）。
2. `buf generate` 执行次数与是否遇到 429。
3. 上面每条命令的输出尾行（原文粘贴；jest 给摘要行）。
4. 对外事实变化清单（供 PRR-15 写文档）：删除与改名的完整清单（自足表述）、`Unsubscribe{channels}` 与部分失败语义、`presence_snapshot` 键、`Connected.subscriptions.ephemeral` 真值、`OutboundMessage.time` 的含义（保留项）。
5. 与规格的任何偏差及理由（尤其：`UnsubscribeAck` 的最终形状、SDK 公开 API 的变化面、example 的改动）。
6. 删除或改写的既有测试断言逐条列出（原断言、新断言、理由）。
````

---

主 agent 验收提示（不随 PR 派发）：

- 范围对照规格文件面；`internal/stream`、`pkg/redisbroker`、`internal/proxy` 不得有改动。
- 自跑：flock 四包 + `-race` 三包 + 双 SDK（Go `-race` 全量、TS build+jest 摘要）+ `_examples` build + `buf lint` + `mise run lint`；`buf generate` 漂移复查（额度内）。
- 抽查：`grep 'survey_reply\|accepted_caps\|request_id'` 在 client 面清零（除 reserved）；`presence_snapshot` 键在 TS converters；`Connected.subscriptions` ephemeral 断言；`MessageBatch` 改名无残留 `clientpb.Publication` 引用；`dispatch_precheck_test` 绿。
