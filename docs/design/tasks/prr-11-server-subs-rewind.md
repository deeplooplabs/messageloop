# PRR-11 规格 — 服务端发起的订阅通知与 rewind / since_time

| 字段 | 值 |
| --- | --- |
| 状态 | 已验收（2026-12-28；留在工作树未提交；完成报告未送达，以 diff 与主 agent 电池为准） |
| 设计依据 | [协议发布前审查](../2026-12-26-protocol-release-review.md) §4.1 P1-5、P1-17、§4.4 P1-27（展开）、§5 草案（`SubscriptionReason`、`Subscribed`、`Unsubscribed`、`Subscription.rewind = 7`、`since_time = 8`）、§10 D12、D24 |
| 依赖 | PRR-10（先落地并验收；串行链 09 → 10 → 11）。`HistoryLatest` 已随 PRR-07 落在 broker 层 |
| 文件面 | `service.proto`、`internal/runtime/{recover,cluster_commands,node}.go`、`internal/session`（`Subscription` 校验与信封构造面）、两套 SDK，以及重新生成的产物 |

## 1. 目标与边界

三件事：服务端发起的订阅变更对客户端可见（P1-5：现在是静默的——客户端不知道自己被 Server API 加了订阅或被 SubRefresh 吊销）；新客户端进房有第三条恢复路径——最近 N 条（`rewind`）与某时刻之后（`since_time`），回放完进实时（P1-27：`fresh` 是全部、`cursor` 是位点，IM 进房要的是"最近 20 条"）；服务端发起的订阅走与客户端一致的校验（P1-17：现在不查目标会话命名空间、不受订阅数上限约束、不触发 `OnSubscribed`）。

不改客户端发起路径的 ack 语义（`subscribe_ack`/`unsubscribe_ack` 照旧，自己的订阅变更不重复发 `subscribed`/`unsubscribed`）；不做"不订阅读历史"的查询信封（D24-B 视需要再议）。

## 2. proto 改动（`service.proto`）

对照 §5 草案（`OutboundMessage` 新增号从 22 起，已核对集群占用至 21）：

```protobuf
message Subscription {
  // ... 1-6 既有字段不动 ...
  // Replay the newest N retained messages for a fresh subscription, then
  // continue live. Ignored when a recovery position exists (cursor or
  // snapshot). Mutually exclusive with since_time.
  uint32 rewind = 7;
  // Replay messages published at or after this Unix epoch millisecond
  // timestamp, then continue live. Same precedence rules as rewind.
  uint64 since_time = 8;
}

enum SubscriptionReason {
  SUBSCRIPTION_REASON_UNSPECIFIED = 0;
  SUBSCRIPTION_REASON_SERVER_API = 1;   // Server API 的 Subscribe / Unsubscribe
  SUBSCRIPTION_REASON_ACL_REVOKED = 2;  // SubRefresh 重新校验被拒
}

message Subscribed {
  repeated Subscription subscriptions = 1;  // 新增的订阅（服务端视角的完整条目）
  SubscriptionReason reason = 2;
}
message Unsubscribed {
  repeated string channels = 1;
  SubscriptionReason reason = 2;
}
// OutboundMessage:  reserved 之外的下一个号：subscribed = 22、unsubscribed = 23
```

## 3. 服务端改动

### 3.1 服务端发起的订阅变更通知（D12 / P1-5）

- 发出点三处：Server API `Subscribe`（目标会话在本节点与跨节点——`cluster_commands` 的会话订阅命令）、Server API `Unsubscribe`（同前）、`SubRefresh` 吊销（`reason=ACL_REVOKED`）。
- 客户端自己发起的 subscribe/unsubscribe、连接恢复时的订阅还原，不发这两类信封（ack 已覆盖）。
- 信封带请求关联：这两类没有请求方，信封 ID 用服务端生成的 UUID（D5 规则的服务器主动帧分支）。

### 3.2 服务端发起订阅的校验对齐（P1-17）

- 目标会话的命名空间检查（越权频道拒绝，与客户端路径同码 `NAMESPACE_MISMATCH`）；`max_subscriptions_per_client` 约束（超限拒绝，行为对齐——断连码不适用服务端操作，返回 RPC 错误/命令失败）；触发 `OnSubscribed`/`OnUnsubscribed` 钩子（PRR-06 的 `$on_*` 路径与身份块）。
- Server API 的 ACL 闸门（`APIDecide`）维持在其 RPC 层，不重复。

### 3.3 `rewind` 与 `since_time`（D24 / P1-27）

- 优先级：恢复位点（快照/已落盘/客户端 cursor）存在 → 照常按位点恢复，`rewind`/`since_time` 忽略（resume 语义不被绕过）；无位点的新订阅 → `rewind` 取留存最新 N 条（broker 的 `HistoryLatest`，PRR-07 已落），`since_time` 取该时刻起的条目（Redis broker：offset 高位毫秒 → 换算下限 offset；memory broker：按 `Publication.Time` 过滤），回放完从末尾进实时。
- 互斥：`rewind` 与 `since_time` 同设 → `BAD_REQUEST`（`request_error`，`metadata.channel`）。与 `fresh=true` 同设 → `fresh` 优先（显式从头）。
- `rewind` N 超过恢复条数上限（默认 1000，所有频道共享）→ 钳制到上限，`recover_complete.truncated` 如实标注。`since_time` 早于留存头 → 从留存头开始（头裁即 `gap` 语义，`gap_reason` 既有）。
- 回放复用既有 Replayer 与 `recover_complete` 终报；`rewind`/`since_time` 只影响起点选择。
- 跨节点恢复快照（`cluster_resume`）带不带新字段：订阅条目是完整 `Subscription`，快照序列化自然带上；恢复侧按上述优先级忽略。

## 4. SDK

- **Go**：`SubscriptionOption` 增加 `WithRewind(n)` 与 `WithSinceTime(ms)`（命名随既有风格）；分发面新增 `subscribed`/`unsubscribed` 两个 outbound 分支与回调（`OnSubscribedChange`/类似命名，随 SDK 事件风格）。
- **TS**：`subscribe` 选项与事件同步；`converters.ts` 两个新信封的解码。
- 两套 SDK 测试：新信封往返、rewind/since_time 线格式、回调触发。

## 5. 重新生成

PRR-01 生成纪律沿用：最多 2 次 `buf generate`。

## 6. 测试与验收

    flock -w 3600 /tmp/messageloop-campaign.lock env MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/session/... ./internal/runtime/... ./internal/serverapi/... -count=1
    (cd sdks/go && go build ./... && go vet ./... && go test -race ./...)
    (cd _examples/chatroom && go build ./...)
    go build ./... && go vet ./...
    (cd sdks/ts && npm run build && npx jest)
    buf lint
    golangci-lint run

jest 不退出属已知：读摘要行后按精确 PID kill。

新增断言至少覆盖：Server API 订阅/退订后目标会话收到对应信封（本节点与跨节点）；SubRefresh 吊销发 `ACL_REVOKED`；客户端自发起路径不多发；服务端发起订阅的命名空间拒绝与上限约束；钩子触发；`rewind` 新客户端拿到最新 N 条后进实时（两种 broker）；`since_time` 起点（Redis 换算、memory 过滤）；互斥与优先级（位点优先、fresh 优先）；钳制与 truncated。

主 agent 验收另跑 `-race` 三包与 `mise run lint`（持锁）。

## 7. 非目标

- 不订阅读历史的查询信封（D24-B）；客户端发起路径的 ack 语义变化；`docs/**`（PRR-15）。
