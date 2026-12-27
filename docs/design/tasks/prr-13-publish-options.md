# PRR-13 规格 — 发布选项：exclude_self 与 idempotency_key

| 字段 | 值 |
| --- | --- |
| 状态 | 已验收（2026-12-29；留在工作树未提交） |
| 设计依据 | [协议发布前审查](../2026-12-26-protocol-release-review.md) §3 P0-2、§6 P2-13、§5 变更表（`Publish.exclude_self = 7`；`idempotency_key` 已占 6 号——本 PR 实现它）、§10 D2（选项 B：按 `(channel, key)` 在 2 分钟窗口内去重，Ably 与 JetStream 的窗口都是 2 分钟） |
| 依赖 | PRR-12（先落地并验收；串行链 11 → 12 → 13） |
| 文件面 | `service.proto`、`internal/session/{client,hub}.go`、`internal/stream`（broker 发布路径的去重标记）、`pkg/redisbroker`（去重键的 Redis 存储）、memory broker、两套 SDK（发布选项），以及重新生成的产物 |

## 1. 目标与边界

两个发布选项补齐：`exclude_self`（P2-13——发布者不收自己的消息回声；Ably `echoMessages`、Pusher `socket_id`、MQTT No Local 均有）；`idempotency_key` 从"有字段无实现"（P0-2：使用者按字段名假设至多一次，实际重复发布）变为真实现——同一 `(channel, key)` 在 2 分钟窗口内只发布一次，重复发布返回首次的 ack。

Server API 的发布不带这两个选项（server.v2.Publication 是另一条消息，不扩）；survey 的"排除自己"是节点级扇出去重，与 `exclude_self` 无关，不动。

## 2. proto 改动（`service.proto`）

```protobuf
message Publish {
  // ... 1-6 既有字段不动（idempotency_key = 6 已存在）...
  // Skip delivering this publication back to the publishing session.
  bool exclude_self = 7;
}
```

`idempotency_key` 的注释从"预留"改写为实现语义：同 `(channel, key)` 在 2 分钟窗口内去重；空串不参与去重；键长上限 128 字节，超限 `BAD_REQUEST`。

## 3. 服务端改动

### 3.1 `exclude_self`（P2-13）

- `internal/session/hub.go` 的扇出循环：`exclude_self` 时跳过发布者自己的订阅者条目（不编码、不入队）。
- **发布者的已投递检查点照常推进到该 offset**：被排除的帧视为已投递——resume 不会重放自己被排除的消息。排除是投递语义（live 回声抑制），不是历史语义（消息照常入历史、别的订阅者照常收）。实现在 hub 的检查点合并处：跳过入队但把该 offset 并入发布者的检查点（与 writer 回填同一入口，注释写明语义）。
- 攒批帧：逐条判定（批内混合自己的与别人的消息时，自己的条目被过滤后重新组帧或跳过该订阅者的批——实现取简单者：该订阅者整批跳过自己的条目，若过滤后为空则不入队）。

### 3.2 `idempotency_key`（P0-2 / D2-B）

- 校验：键非空时长度 ≤128 字节，超限 `BAD_REQUEST`（`request_error`）。
- 去重键 `(channel, idempotency_key)`，窗口 2 分钟：
  - **Redis broker**：发布路径先 `SET ml:idem:{channel}:{sha256(key)} <offset> NX EX 120`（键做 sha256，不落原文；channel 含命名空间）。命中已存在 → 读出首次 offset，标记重复、跳过发布；未命中 → 正常发布后写入实际 offset。
  - **memory broker**：同语义的进程内表（map + 时间戳，惰性清理）；单节点内存语义，重启即空——文档如实（PRR-15）。
- 重复发布的 ack：回显请求 ID 的正常 `PublishAck`，`position` 带首次发布的 position（Redis 值里存了 offset；epoch 一致性按当前 epoch 判断，epoch 变了视为不复用——键里不含 epoch，命中后校验存储值的 epoch 与当前一致才判重复）。transient 消息的重复：跳过发布，ack 无 position（transient 本就无）。
- broker 发布路径的返回面扩展「重复 + 首次 offset」标记（`internal/stream` 的发布接口与两个实现同步；`PublishForAPI` 的 Server API 路径不参与去重）。
- 重写 `internal/session/phase_a_audit_test.go` 的 `TestAudit_IdempotencyKeyIgnored_PublishTwice`：断言反转——同 key 二次发布被去重（只入一次历史、ack 带首次 position），不同 key 正常两次，窗口过期后（测试里缩短窗口或注入时钟）重新可发布。

### 3.3 metric

新增 counter `publish_idempotent_duplicates_total`（重复命中计数；标签 channel 不加——基数），定义处随既有 metrics 文件。

## 4. SDK

- **Go**：发布选项 `WithExcludeSelf()` 与 `WithIdempotencyKey(key)`（或发布参数结构，随 SDK 风格；`WithPublishToken` 先例）。
- **TS**：`publish` 选项同步（`excludeSelf`、`idempotencyKey`）。
- 两套 SDK 测试：选项进线格式；不含选项时字段缺省。

## 5. 重新生成

PRR-01 生成纪律沿用：最多 2 次 `buf generate`。

## 6. 测试与验收

    flock -w 3600 /tmp/messageloop-campaign.lock env MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/session/... ./internal/runtime/... ./internal/stream/... ./pkg/redisbroker/... -count=1
    (cd sdks/go && go build ./... && go vet ./... && go test -race ./...)
    go build ./... && go vet ./...
    (cd sdks/ts && npm run build && npx jest)
    buf lint
    golangci-lint run

jest 不退出属已知：读摘要行后按精确 PID kill。

新增断言至少覆盖：`exclude_self` 下发布者不收自己（同频道其他订阅者收到）；发布者检查点推进（重连 resume 不重放被排除消息）；混合攒批的条目过滤；`idempotency_key` 同 key 两次只入一次历史、二次 ack 带首次 position；不同 key 两次都入；键超长拒；transient 去重；Redis 重启后窗口内仍去重（TTL 未过）；memory broker 的进程内语义。

主 agent 验收另跑 `-race` 三包与 `mise run lint`（持锁）。

## 7. 非目标

- Server API 发布的去重与排除；全局有序 ID 生成；跨频道去重；`docs/**`（PRR-15）。
