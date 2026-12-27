# PRR-12 规格 — SubRefresh 重定形状

| 字段 | 值 |
| --- | --- |
| 状态 | 已验收（2026-12-29；留在工作树未提交） |
| 设计依据 | [协议发布前审查](../2026-12-26-protocol-release-review.md) §4.1 P1-6；§10 D13（选项 A） |
| 依赖 | PRR-11（先落地并验收；串行链 10 → 11 → 12）。`unsubscribed{ACL_REVOKED}` 通知已随 PRR-11 存在 |
| 文件面 | `service.proto`、`internal/session/client.go`（subrefresh 处理）与测试、两套 SDK（`SubRefresh` API 与 ack 处理）与测试，以及重新生成的产物 |

## 1. 目标与边界

`SubRefresh` 名不副实的现状（P1-6）：请求只有频道列表、**带不了新 token**；代理拒绝与后端故障**一律吊销**订阅；吊销对客户端不可见（PRR-11 已补通知）；ack 是空消息。重定形状（D13-A）：

- 请求改为「频道 + token」的列表——把刷新后的 token 送进 SubscribeAcl 校验；
- ack 返回**被吊销的频道**；
- **后端故障不吊销**：代理调用失败（超时、网络、5xx 形态错误）时该频道保持订阅，如实上报；
- 代理明确拒绝（ACL deny）才吊销，吊销走完整路径（退订、presence leave、`$on_unsubscribed` 钩子、`unsubscribed{ACL_REVOKED}` 通知——PRR-11 的发出点）。

## 2. proto 改动（`service.proto`）

```protobuf
message SubRefresh {
  repeated SubRefreshItem items = 1;  // 逐频道的新 token；只列要刷新的频道
}
message SubRefreshItem {
  string channel = 1;
  string token = 2;  // 该频道刷新后的订阅 token；空串 = 无 token 可带（照常校验）
}
message SubRefreshAck {
  repeated string revoked = 1;  // 本次被吊销的频道（仅 ACL 拒绝）；其余频道保持订阅
}
```

旧 `channels` 字段删除并 `reserved`。

## 3. 服务端改动（`internal/session/client.go` 的 subrefresh 处理）

- 逐 item 校验：频道为空/通配 → `BAD_REQUEST`（`request_error`，`metadata.channel`）；跨命名空间 → `NAMESPACE_MISMATCH`（`metadata.channel`）；会话未持有该频道 → `BAD_REQUEST`（`metadata.channel`）——软错误，连接不断，整个请求仍会被 ack（空 `revoked` 或已吊销部分，照 PRR-08 退订的先例）。
- 持有的频道走既有 SubscribeAcl 代理路径，但 **token 用 item 的**（不是订阅时的旧 token）。
- 结果三分：
  - 代理允许或无路由匹配 → 保持订阅，不进 `revoked`；
  - 代理明确拒绝（返回 `Error`）→ 吊销：完整退订路径 + `unsubscribed{ACL_REVOKED}` + `$on_unsubscribed` 钩子 + presence leave，进 `revoked`；
  - 代理调用失败（`err != nil`：超时/网络/编解码）→ **不吊销**，发一帧顶层 `error`（`PROXY_ERROR`、`proxy_error`、固定文案 `subscription refresh backend failed`、`metadata.channel`），不进 `revoked`，原文进日志。
- ack 回显：`Subscribed`/`Subscription` 的关联规则照旧（`sub_refresh_ack` 帧回显请求信封 ID）。
- 吊销路径复用 PRR-08 退订的既有函数面（含 presence leave 与钩子），不另写一套。

## 4. SDK

- **Go**：`SubRefresh` API 从 `channels ...string` 改为接受 `channel → token` 的入参（`SubRefreshItem` 切片或 `(channel, token)` 对，随 SDK 风格）；ack 类型带 `Revoked []string`。
- **TS**：同形（`subRefresh(items: {channel, token}[])`，ack `revoked: string[]`）。
- 两套 SDK 测试：新线格式、吊销列表、后端故障不吊销（error 帧到达但订阅仍在）。

## 5. 重新生成

PRR-01 生成纪律沿用：最多 2 次 `buf generate`。

## 6. 测试与验收

    flock -w 3600 /tmp/messageloop-campaign.lock env MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/session/... ./internal/runtime/... -count=1
    (cd sdks/go && go build ./... && go vet ./... && go test -race ./...)
    go build ./... && go vet ./...
    (cd sdks/ts && npm run build && npx jest)
    buf lint
    golangci-lint run

jest 不退出属已知：读摘要行后按精确 PID kill。

新增断言至少覆盖：新 token 进 SubscribeAcl 请求（代理侧可见）；允许/拒绝/故障三分（拒绝进 `revoked` 并走完整吊销路径含通知与钩子；故障发 `PROXY_ERROR` 帧且订阅仍在、不进 `revoked`）；四类入参拒绝带 `metadata.channel`；ack 的 `revoked` 与信封 ID 回显。

主 agent 验收另跑 `-race` 三包与 `mise run lint`（持锁）。

## 7. 非目标

- 订阅 token 的持久化或自动续期；`Connect.subscriptions` 的 token 语义变化；`docs/**`（PRR-15）。
