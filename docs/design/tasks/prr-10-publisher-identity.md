# PRR-10 规格 — 消息的发布者身份与发布时间

| 字段 | 值 |
| --- | --- |
| 状态 | 已验收（2026-12-28；留在工作树未提交） |
| 设计依据 | [协议发布前审查](../2026-12-26-protocol-release-review.md) §4.1 P1-9、§4.4 P1-26、§9（Ably/PubNub/Centrifugo 均带）；§5 变更表（`Message.publish_time = 7`、`Message.client_info = 8`、`ClientInfo`）；§10 D15、D23 |
| 依赖 | PRR-09（先落地并验收；串行链 08 → 09 → 10） |
| 文件面 | `service.proto`、`internal/session/{client,hub}.go`、`internal/stream/**`（`Publication` 结构与序列化）、`pkg/redisbroker`（流存储序列化）、`internal/runtime`（发布路径与回放拼装）、`internal/serverapi`（Server API 发布的时间戳）、两套 SDK，以及重新生成的产物 |

## 1. 目标与边界

两条线格式事实补上：每条消息带**服务端盖章的原始发布时间**（P1-9：信封 `time` 是发送时间、回放时是回放时间，`publish_time` 随历史持久化，回放时还原原始时间）；每条消息带**服务端填写的发布者身份**（P1-26：`metadata` 是发布者自填、可伪造"发送者"；Ably/PubNub/Centrifugo 都有服务端身份）。`client_info` 由服务端在发布路径填写，客户端传入的任何身份字段不参与；Server API 发布的消息不带 `client_info`（调用方是 API key/admin，无自然客户端身份），但带 `publish_time`。字段存在之前写入的历史无法回填——不做回填（无兼容要求）。

信封 `OutboundMessage.time` 保留（发送时间），与 `publish_time` 的区别由 PRR-15 写文档。

## 2. proto 改动（`service.proto`）

对照 §5 变更表：

```protobuf
message Message {
  // ... 1-6 既有字段不动 ...
  // Original publish time, Unix epoch milliseconds, stamped by the server
  // and persisted with history; replays carry the original time (unlike
  // the envelope time, which is the send time).
  int64 publish_time = 7;
  // Server-stamped publisher identity. Client-published messages carry the
  // authenticated session's identity; Server API publications leave it
  // empty. Never client-fillable.
  ClientInfo client_info = 8;
}

message ClientInfo {
  string user_id = 1;
  string client_id = 2;   // Connect.client_id（设备/端）
  string session_id = 3;
}
```

## 3. 服务端改动

- **客户端发布路径（`internal/session/client.go` 的 `handlePublish` 族）**：发布时在出站 `Message` 上盖 `publish_time`（服务端当前毫秒）与 `client_info`（`UserID`=鉴权 user、`ClientID`=`Connect.client_id`、`SessionID`=会话 ID）。客户端入站 `Publish` 里若有任何自称身份字段——没有，`Publish` 本就不带；确认即可。
- **存储层（`internal/stream`、`pkg/redisbroker`）**：流层 `Publication` 结构增加 `ClientInfo`（时间已有 `Time` 字段，`publish_time` 映射它）。Redis 的流存储序列化带上 `client_info`（按现有 Publication 编码形态最小扩展——新字段、旧记录缺省为空，protobuf 缺省语义，无双读）。memory broker 同构。
- **投递与回放拼装（`internal/session/hub.go`、`internal/runtime/recover.go`）**：扇出与回放构造客户端 `Message` 时从 `Publication` 填 `publish_time`（= 存储 Time）与 `client_info`。回放消息的 `replay=true` 语义不变；`publish_time` 是原始时间这一点是 P1-9 的核心。
- **Server API 发布（`internal/serverapi`）**：`publish_time` 盖章；`client_info` 留空。定向会话投递同样只带 `publish_time`。
- **transient 消息**：`publish_time` 与 `client_info` 照盖（无 offset、不入历史，但线上两字段都在）。
- **集群**：分片 pub/sub 与非阻塞扇出路径透传新字段（`Publication` 结构携带即随既有路径走；核对 redisbroker 的 fanout 序列化面）。

## 4. SDK 与示例

- **Go**：`Message` 类型面暴露 `PublishTime`（`time.Time` 或毫秒，随 SDK 既有风格——`ConnectedAt` 等先例）与只读 `ClientInfo`；发布 API 无变化（身份由服务端填）。
- **TS**：`converters.ts` 与类型面同步（`publish_time`、`client_info` 透出）。
- 示例无需必改；chatroom 若要显示发送者可用 `client_info.user_id`（可选，不做也行）。
- 两套 SDK 测试：发布→订阅往返断言两字段；回放断言 `publish_time` 为原始时间。

## 5. 重新生成

PRR-01 生成纪律沿用：最多 2 次 `buf generate`。

## 6. 测试与验收

    flock -w 3600 /tmp/messageloop-campaign.lock env MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/session/... ./internal/runtime/... ./internal/stream/... ./pkg/redisbroker/... ./internal/serverapi/... -count=1
    (cd sdks/go && go build ./... && go vet ./... && go test -race ./...)
    (cd _examples/chatroom && go build ./...)
    go build ./... && go vet ./...
    (cd sdks/ts && npm run build && npx jest)
    buf lint
    golangci-lint run

jest 不退出属已知：读摘要行后按精确 PID kill。

新增断言至少覆盖：客户端发布的消息两字段非零且等于会话身份；Server API 发布带 `publish_time`、`client_info` 为空；回放消息的 `publish_time` 等于存储时间而非回放时间；Redis 重启后回放仍带身份与原始时间；transient 消息带两字段；攒批帧内逐条带各自身份。

主 agent 验收另跑 `-race` 三包与 `mise run lint`（持锁）。

## 7. 非目标

- 旧历史回填（无兼容要求）、按频道策略开关身份附带（D23-C 已否）、`metadata` 的清理（发布者仍可自填非身份元数据）。
- 信封 `time` 的语义变化（保留发送时间含义，PRR-15 写明两者区别）。
- `docs/**`（PRR-15）。
