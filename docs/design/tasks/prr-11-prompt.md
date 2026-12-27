# PRR-11 实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

依赖：PRR-10（必须已落地并验收；串行链 09 → 10 → 11）。行号以派发时的 `main` 为准，一律 grep 重锚。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录（工作目录）：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **PRR-11（服务端发起的订阅通知与 rewind / since_time）**。唯一规格书（必须先通读再动手）：

docs/design/tasks/prr-11-server-subs-rewind.md

背景设计（只读，按编号查）：docs/design/2026-12-26-protocol-release-review.md 的 P1-5、P1-17、P1-27（展开）、§5 草案与 §10 的 D12、D24。

规格与本提示冲突时以规格为准。字段号照规格 §2（`Subscription.rewind = 7`、`since_time = 8`、`OutboundMessage.subscribed = 22`、`unsubscribed = 23`）。§3.3 的优先级与互斥规则是语义裁决，照办。

## 动手前先读

- `proto/messageloop/client/v2/service.proto`（`Subscription`、`OutboundMessage` 当前的 oneof 与既有号占用）。
- `internal/runtime/recover.go`：恢复起点选择（快照/已落盘/客户端 cursor 三者取最大处）、Replayer、`recover_complete` 终报——`rewind`/`since_time` 是起点选择的两个新分支。
- `internal/stream`：`HistoryLatest`（PRR-07 落）、`HistoryPage`；Redis broker 的 offset 高位毫秒时间戳（`pkg/redisbroker/history.go`）；memory broker 的 `Publication.Time`。
- `internal/runtime/cluster_commands.go`：Server API 的会话订阅/退订命令路径（本节点与跨节点）；`node.go` 的对应入口与 `SubRefresh` 吊销路径（`internal/session/client.go` 的 subrefresh 处理）。
- `internal/session`：`Subscription` 校验面（`rewind`/`since_time` 的互斥与优先级在这里）、钩子触发面（PRR-06 的 `$on_*` 与身份块）、`dispatch_precheck_test`（新 outbound 不进清单——清单只管入站；确认）。
- `internal/serverapi`：Subscribe/Unsubscribe RPC 的现有校验（`APIDecide` 闸门不动）。
- 两套 SDK：`sdks/go` 的订阅选项风格与事件回调面、`sdks/ts/src/message/converters.ts` 与 `src/client/client.ts` 的分发。
- 注意：PRR-02 至 10 刚改过这些包，行号大幅漂移，一律符号 grep 重锚。

## 硬性约束

- 只改规格文件面列出的文件与测试。`internal/proxy`、`internal/occupancy`、`internal/stream`（起点选择之外的零改动；若 Redis 时间换算需要在 redisbroker 加一个小助手，属文件面）、`internal/channel` 一律不动。
- 客户端自发起的订阅变更不发新信封；恢复还原不发；信封 ID 用服务端 UUID。
- 服务端发起订阅的校验对齐三件套：命名空间、订阅数上限、`$on_*` 钩子。
- 优先级与互斥照 §3.3：位点优先（rewind/since_time 忽略）、fresh 优先、rewind×since_time 同设 BAD_REQUEST（`metadata.channel`）、rewind 钳制 + truncated、since_time 头裁走 gap 语义。
- 生成纪律：最多 2 次 `buf generate`，proto 全改完、`buf lint` 0 之后跑第一次；不带 `--path`、不带 `--clean`。
- 不要 `git commit` / `git push`；改动留在工作树。工作树里 `docs/design/` 与其他 PR 的已验收未提交改动照「不还原、不修改、不提交」处理。临时文件只放 `/tmp`。
- gofmt 你改动的 Go 文件。
- 测试命令（Redis 已在 127.0.0.1:6379；DB 不取新号；凡用到 Redis 的 go test 命令包在 `flock -w 3600 /tmp/messageloop-campaign.lock ` 里执行；jest 不退出属已知：读摘要行后按精确 PID kill，绝不 `pkill -f`）：

  flock -w 3600 /tmp/messageloop-campaign.lock env MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/session/... ./internal/runtime/... ./internal/serverapi/... -count=1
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
4. 对外事实变化清单（供 PRR-15 写文档）：两个新信封与触发矩阵（谁发、何时不发、reason 取值）、服务端发起订阅的校验对齐、`rewind`/`since_time` 的语义与优先级/互斥/钳制规则（自足表述）。
5. 与规格的任何偏差及理由（尤其：起点选择在 recover.go 的接入形态、Redis 时间换算的实现、SDK 回调命名、跨节点命令的扩展点）。
6. 删除或改写的既有测试断言逐条列出（原断言、新断言、理由）。
````

---

主 agent 验收提示（不随 PR 派发）：

- 范围对照规格文件面；`internal/proxy`、`internal/occupancy` 零改动。
- 自跑：flock 三包 + `-race` 三包 + 双 SDK + `buf lint` + `mise run lint`；生成漂移复查（额度内）。
- 抽查：22/23 号未被占用冲突；`rewind`×`since_time` 同设拒；位点优先忽略 rewind；Server API 订阅后目标会话收到 `Subscribed{SERVER_API}`（本节点+跨节点两路）；客户端自发起不多发；钩子对齐。
