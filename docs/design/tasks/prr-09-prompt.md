# PRR-09 实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

依赖：PRR-08（必须已落地并验收；`PresenceInfo` 已在 shared）。行号以派发时的 `main` 为准，一律 grep 重锚。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录（工作目录）：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **PRR-09（Presence 枚举、成员数据与 UPDATE）**。唯一规格书（必须先通读再动手）：

docs/design/tasks/prr-09-presence-data.md

背景设计（只读，按编号查）：docs/design/2026-12-26-protocol-release-review.md 的 P1-2、P1-28、§5 草案与 §10 的 D11、D25。

规格与本提示冲突时以规格为准。字段号照规格 §2（源自 §5 草案）。

## 动手前先读

- `proto/messageloop/client/v2/service.proto`（`PresenceEvent`/`PresenceSnapshot`/`PresenceQuery` 当前形态与注释）与 `shared/v2/types.proto`（PRR-08 下沉后的 `PresenceInfo`）。
- `internal/occupancy/`：成员记录结构、gen 推进、快照构造、presence 事件出口（grep `PresenceEvent{`、`Gen`）。
- `internal/session/client.go`：`handlePresenceQuery`（校验先例：精确频道/命名空间/策略开关/`metadata.channel`）、`handleSurveyRequest` 的软错误形态；`dispatch_precheck_test.go` 清单。
- `internal/runtime`：presence 事件进 live bus 的路径、`PresenceBatch` 攒批器、跨节点 occupancy 同步。
- `pkg/redisbroker`：presence 的 Redis 存储形态（记录结构、编解码）。
- `cmd/loadgen/presence.go`（动作字符串）；`_examples/chatroom` 的 goclient 与 web（action 比较）。
- 两套 SDK：`sdks/go` 的 presence 类型面、`sdks/ts/src/message/converters.ts` 与 `src/client/client.ts` 的 presence 分发。
- 注意：PRR-02/05/06/07/08 刚改过这些包，行号大幅漂移，一律符号 grep 重锚。

## 硬性约束

- 只改规格文件面列出的文件与测试。`internal/stream`（除 presence 事件类型引用的编译面）、`internal/proxy`、`internal/serverapi`（确认零改动）一律不动。
- `data` 是整体覆盖写；不做合并、TTL、按 user 聚合。
- UPDATE 与 join/leave 走同一 gen 推进；快照自愈语义不变。
- `presence_update` 的拒绝形态照 `presence_query` 先例（`BAD_REQUEST`/`request_error` 或对应码，带 `metadata.channel`）。
- 生成纪律：最多 2 次 `buf generate`，proto 全改完、`buf lint` 0 之后跑第一次；不带 `--path`、不带 `--clean`。
- 不要 `git commit` / `git push`；改动留在工作树。工作树里 `docs/design/` 与其他 PR 的已验收未提交改动照「不还原、不修改、不提交」处理。临时文件只放 `/tmp`。
- gofmt 你改动的 Go 文件。
- 测试命令（Redis 已在 127.0.0.1:6379；DB 不取新号；凡用到 Redis 的 go test 命令包在 `flock -w 3600 /tmp/messageloop-campaign.lock ` 里执行；jest 不退出属已知：读摘要行后按精确 PID kill，绝不 `pkill -f`）：

  flock -w 3600 /tmp/messageloop-campaign.lock env MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/occupancy/... ./internal/runtime/... ./internal/session/... ./pkg/redisbroker/... ./internal/serverapi/... -count=1
  (cd sdks/go && go build ./... && go vet ./... && go test -race ./...)
  (cd cmd/loadgen && go build ./...)
  (cd _examples/chatroom && go build ./...)
  go build ./... && go vet ./...
  (cd sdks/ts && npm run build && npx jest)
  buf lint
  golangci-lint run

## 完成报告（必须交回，中文）

1. 改动文件清单（含重新生成的产物清单与 `git diff --stat` 尾行）。
2. `buf generate` 执行次数与是否遇到 429。
3. 上面每条命令的输出尾行（原文粘贴；jest 给摘要行）。
4. 对外事实变化清单（供 PRR-15 写文档）：`PresenceAction` 枚举与 JSON 枚举名、`PresenceInfo.data`、`presence_update` 入站信封与校验规则、UPDATE 的 gen 与快照自愈语义、Redis 存储形态变化。
5. 与规格的任何偏差及理由（尤其：occupancy 记录结构的改法、Redis data 的存储形态、攒批器对 UPDATE 的处理、SDK API 的最终命名）。
6. 删除或改写的既有测试断言逐条列出（原断言、新断言、理由）。
````

---

主 agent 验收提示（不随 PR 派发）：

- 范围对照规格文件面；`internal/serverapi` 零改动、`internal/proxy` 零改动。
- 自跑：flock 五包 + `-race` 三包 + 双 SDK + loadgen/chatroom build + `buf lint` + `mise run lint`；生成漂移复查（额度内）。
- 抽查：action 枚举线上为 `JOIN`/`LEAVE`/`UPDATE`；`presence_update` 四类拒绝带 `metadata.channel`；UPDATE 推进 gen 且快照可自愈；`dispatch_precheck_test` 清单含 14 号；loadgen/chatroom 无小写动作字符串残留。
