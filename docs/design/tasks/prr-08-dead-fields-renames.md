# PRR-08 规格 — 死字段清理、caps 删除、频道列表化退订与跨包去重

| 字段 | 值 |
| --- | --- |
| 状态 | 已验收（2026-12-28；留在工作树未提交；验收含测试替身并发 race 的主 agent 修复） |
| 设计依据 | [协议发布前审查](../2026-12-26-protocol-release-review.md) §3 P0-3；§4.1 P1-3（清单）、P1-4；§6 P2-1、P2-2、P2-3；§5 变更表；§10 D21、D3 |
| 依赖 | PRR-07（先落地并验收；两者都改 proto 并重新生成，串行） |
| 文件面 | `proto/messageloop/{client,shared,proxy,server}/v2/*.proto`、`internal/session/**`（信封分发、connect/subscribe/unsubscribe 路径）、两套 SDK（`sdks/go/**`、`sdks/ts/src/**`）、`_examples/chatroom`（goclient、e2e、web 的 unsubscribe 调用）、`sdks/go/example/proxyserver`，以及重新生成的产物 |

## 1. 目标与边界

发布前最后一次机会把"永远不会被用"的线格式成员清掉（发布后再删就是破坏性变更）：死信封与死字段删除并 `reserved`；假的 caps 协商删除（D3-A，集群设计已裁决）；`Unsubscribe` 改为频道列表；`PresenceInfo` 下沉 shared 消除双包重复；outbound `presence` 改名 `presence_snapshot`（它就是快照）；`Connected.subscriptions` 回填 `ephemeral`（P1-4，SDK 以服务端列表为权威却拿不到真值）。`client.v2.Publication` 改名 `MessageBatch` 消除与 `server.v2.Publication` 的同名异义；`server.v2.Publication` 保留（PRR-07 刚把它的语义写进 `PublicationResult`，改名翻新面大、收益低——§5 变更表本就未列双包改名）。

不要求向后兼容：SDK 与服务端同步改，旧字段一律 `reserved`（protobuf 卫生，不是兼容层）。

## 2. proto 改动

对照 §5 变更表，逐条（号照表，删除项 `reserved`）：

| 文件 | 变更 |
| --- | --- |
| `service.proto` `OutboundMessage` | 删除 `survey_reply`（13 号，`reserved 13`）——服务端从不构造，Go SDK 注释称 legacy echo 并忽略，TS 分发无此分支 |
| `service.proto` `OutboundMessage` | `presence`（15 号）改名 `presence_snapshot`，号不变 |
| `service.proto` `Connect` | 删除 `caps`（`reserved 7`）；`Connected` 删除 `accepted_caps`（`reserved 5`）——`accepted = connect.caps` 的假协商（`internal/session/client.go` 的 `finishConnect`，grep `AcceptedCaps`）一并删除 |
| `service.proto` `Unsubscribe` | `repeated Subscription subscriptions = 1` 改为 `repeated string channels = 1`；`UnsubscribeAck` 由回显 `Subscription` 列表改为 `repeated string channels = 1`（成功退订的频道；部分失败走错误帧，见 §3） |
| `service.proto` `SubscribeAck` | 删除 `error`（`reserved 5`；PRR-01 已把注释改成"本服务端不设置"） |
| `service.proto` `RecoverState` | 删除 `RECOVER_STATE_FAILED`（enum 值 `reserved 4;` 与名字） |
| `service.proto` `RpcReply` | 删除 `request_id`（`reserved 1`）——两套 SDK 都按信封 ID 关联，无人读它 |
| `service.proto` `InboundMessage` | 删除 `time`（`reserved 2`）——服务端只在重构 Subscribe 时原样拷贝、从不读取（`internal/session/namespace.go` 的拷贝点一并删）；`OutboundMessage.time` 保留（发送时间戳，含义由 PRR-15 写明） |
| `service.proto` `Publication` | 改名 `MessageBatch`（`repeated Message messages = 1` 不变）——仅改消息名，字段不动 |
| `types.proto` / `service.proto` / `api.proto` | `PresenceInfo` 下沉到 `shared/v2/types.proto`（字段号随原 client 版：`session_id=1、user_id=2、client_id=3、connected_at=4`；`data=5` 是 PRR-09 的事，本 PR 不加）；client 与 server 两处引用改指 shared |
| `proxy.proto` `UserInfo` | 删除 `username`、`token`、`client_type`、`client_id`（全部 `reserved`）——服务端只读 `id` 与 `namespace`（`internal/session/client.go` 鉴权落位点）；示例后端若回填这些字段一并改 |

`Publish.idempotency_key`（6 号）**不动**：D2 选了实现，归 PRR-13。

## 3. 服务端改动（`internal/session`）

- 信封分发：入站 `Unsubscribe` 新形状（`channels`）；出站构造面把 `presence` 信封字段改用 `presence_snapshot`；`MessageBatch` 改名的编译波及（hub 的攒批构造等）。
- `finishConnect`：删除 caps 回显；`Connected.subscriptions` 回填 `ephemeral`（当前只填 channel——grep `Connected{` 的构造与 `Subscriptions:` 回填处；hub 的订阅记录里有 ephemeral 真值）。
- `handleUnsubscribe`：按 `channels` 列表退订； ACL/存在性按频道处理，失败频道发顶层 `error`（带 `metadata.channel`，PRR-02 的键表）——`NAMESPACE_MISMATCH` 的逐频道错误路径已有同形先例。
- `SubscribeAck.error`、`RpcReply.request_id`、入站 `time`、`RECOVER_STATE_FAILED`、出站 `survey_reply` 的引用面全部为零（P1-3 的证据），预期只有生成代码层面的删除。
- `dispatch_precheck_test.go`：入站信封清单不变（Unsubscribe 仍是 5 号成员，形状变了不是新增变体）；若清单断言到字段形状则同步。

## 4. SDK 与示例

两套 SDK 同步（服务端与 SDK 一起发版，无兼容层）：

- **Go（`sdks/go`）**：`Unsubscribe` API 改传频道列表（公开 API 若已是 `[]string` 则只动线格式层）；`Publication`→`MessageBatch` 的类型引用；出站信封不再填 `time`（若有）；caps 相关代码（预期没有，grep `Caps`）；`survey_reply` 的 legacy-echo 注释与忽略分支删除；`Connected.subscriptions` 覆盖本地状态处改为保留 ephemeral 真值（P1-4 的 SDK 面，`sdks/go/client.go` 的订阅覆盖点——注释声称服务端列表对 ephemeral 权威，现在成真）。
- **TS（`sdks/ts`）**：`converters.ts` 的 `presence` 键改 `presence_snapshot`；`Publication` 类型引用；`Unsubscribe` 载荷改频道数组；分发面无 `survey_reply` 分支（确认即可）。
- **示例**：`_examples/chatroom` 的 goclient / e2e / web 三处 unsubscribe 调用随 API 调整；`sdks/go/example/proxyserver` 的 `UserInfo` 回填收缩为 `id`+`namespace`。
- SDK 测试同步（两套 SDK 的单测 + e2e 里断言旧字段/旧形状的用例）。

## 5. 重新生成

PRR-01 的生成纪律沿用：最多 2 次 `buf generate`，proto 全改完、`buf lint` 0 之后跑第一次。

## 6. 测试与验收

    flock -w 3600 /tmp/messageloop-campaign.lock env MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/session/... ./internal/runtime/... ./internal/serverapi/... ./internal/occupancy/... -count=1
    (cd sdks/go && go build ./... && go vet ./... && go test -race ./...)
    (cd sdks/ts && npm run build && npx jest)
    (cd _examples/chatroom && go build ./...)
    go build ./... && go vet ./...
    (cd protocol && go build ./... && go vet ./...)
    (cd protocol/proxyserver && go test -race ./...)
    (cd sdks/ts && npx tsc --noEmit)
    buf lint
    golangci-lint run

jest 不退出属已知现象：读摘要行后按精确 PID kill（绝不 `pkill -f`）。

新增断言至少覆盖：`Unsubscribe{channels}` 与逐频道错误（`metadata.channel`）；`Connected.subscriptions` 的 `ephemeral` 真值（含 resume 后）；caps 字段在线格式上消失（JSON 断言无 `accepted_caps`）；`presence_snapshot` 键；退订 ack 回显频道。

主 agent 验收另跑 `-race` 三包与 `mise run lint`（持锁）。

## 7. 非目标

- `Publish.idempotency_key`（PRR-13 实现）、`PresenceInfo.data` 与 `presence_update`（PRR-09）、`publish_time`/`client_info`（PRR-10）、`rewind`/`since_time`（PRR-11）。
- `client.v2` 与 `server.v2` 的 `SurveyRequest`/`SurveyResult` 双包同名（§5 未列去重；语义不同族，PRR-15 文档说明）。
- `server.v2.Publication` 改名（保留，见 §1）。
- `docs/**`（PRR-15）。
