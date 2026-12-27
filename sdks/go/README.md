# MessageLoop Go SDK

MessageLoop 的官方 Go 客户端 SDK，独立 Go module（`github.com/deeplooplabs/messageloop/sdks/go`），支持 WebSocket、gRPC 与 QUIC 三种传输、代理（proxy）后端支持。

- 详细使用指南见 `docs/developer/07-sdk-go.md`（仓库文档）。
- 旧 CloudEvents 写法纠正见 `MIGRATION_GUIDE.md`。

## 安装

```bash
go get github.com/deeplooplabs/messageloop/sdks/go
```

## 快速开始

```go
import messageloopgo "github.com/deeplooplabs/messageloop/sdks/go"

client, err := messageloopgo.Dial("ws://localhost:9080/ws", messageloopgo.WithClientID("app-1"))
// 或 messageloopgo.DialGRPC("localhost:9090", ...)（TLS：加 messageloopgo.WithTLS() 或 WithTLSConfig(...)）
// 或 messageloopgo.DialQUIC("localhost:4433", messageloopgo.WithInsecureSkipVerify(), ...)
if err != nil {
    panic(err)
}
defer client.Close()

if err := client.Connect(context.Background()); err != nil {
    panic(err)
}

// 订阅（等待服务端 SubscribeAck，返回即服务端已注册；见下文「订阅生效契约」）
if err := client.Subscribe("chat.general"); err != nil {
    panic(err)
}
client.OnMessage(func(messages []*messageloopgo.Message) {
    for _, msg := range messages {
        fmt.Println(msg.Data.AsText())
    }
})

// 发布（fire-and-forget）
msg := messageloopgo.NewMessageWithData("chat.message", messageloopgo.NewTextData("hello"))
if err := client.Publish("chat.general", msg); err != nil {
    panic(err)
}

// RPC
resp := messageloopgo.NewMessage("")
if err := client.RPC(ctx, "user.service", "GetUser", req, resp); err != nil {
    panic(err)
}
```

## 订阅级 / 发布级鉴权 token

- `SubscribeWith(channel, messageloopgo.WithSubscriptionToken("..."))`：订阅时携带订阅级 token，服务端会将其传给订阅 ACL proxy。重连自动重订阅时 token 随订阅状态保存与恢复。
  - 命名说明：`WithToken` 已被客户端级连接鉴权 token 占用（`Dial(..., WithToken(...))`），故订阅级选项命名为 `WithSubscriptionToken`。
- `PublishWith(channel, msg, messageloopgo.WithPublishToken("..."))`：发布时携带发布级 token，服务端会将其传给发布 ACL proxy。
- `PublishWith(channel, msg, messageloopgo.WithExcludeSelf())`：发布者不收自己这条消息的实时回声（消息照常入历史、别的订阅者照常收；发布者的恢复位点仍越过该 offset，resume 不重放）。
- `PublishWith(channel, msg, messageloopgo.WithIdempotencyKey("key"))`：幂等发布——同 `(channel, key)` 在 2 分钟窗口内只发布一次，重复发布的 ack 带首次发布的 offset；键 ≤128 字节，空串不去重。
- `WithEphemeral(true)`：订阅标记为 ephemeral（不注册 presence、重连不持久化）。

```go
if err := client.SubscribeWith("secure.ch",
    messageloopgo.WithSubscriptionToken("sub-token"),
    messageloopgo.WithEphemeral(false),
); err != nil {
    panic(err)
}

if err := client.PublishWith("secure.ch", msg, messageloopgo.WithPublishToken("pub-token")); err != nil {
    panic(err)
}
```

## 等待发布确认：PublishWithAck

`PublishWithAck(ctx, channel, msg, opts...)` 等待服务端 `PublishAck` 并返回 broker 分配的 offset；ctx 超时/取消、连接断开或 `Close()` 时 pending 发布会被 reject 并清理，调用方可据此重试。`Publish`（fire-and-forget）行为保持不变。

```go
ctx := context.Background()
offset, err := client.PublishWithAck(ctx, "chat.general", msg)
if err != nil {
    // 超时/断连/服务端错误：可安全重试
    return err
}
fmt.Println("committed at offset", offset)
```

## 订阅生效契约

`Subscribe` / `SubscribeWith` / `Unsubscribe` 默认等待服务端 Ack（与 `PublishWithAck` 同一等待先例）：**返回 nil 即服务端已注册 / 已移除订阅**（Ack 回显请求 Id，SDK 按其关联 pending）。「订阅后立即从另一连接发布」因此不再与在途订阅竞速导致消息静默丢失。

- 超时复用 `WithRPCTimeout`（默认 30s，`<=0` 表示不设默认超时，仅由 Ack / 断连 / `Close()` 解除等待）；超时错误形如 `subscribe ack timeout` / `unsubscribe ack timeout`。
- 服务端以顶层 Error 信封拒绝（回显请求 Id）时立即失败，错误携带服务端 code/message。
- 连接断开或 `Close()` 时所有 in-flight 订阅/退订以错误（`connection lost before subscribe ack` / `client closed before ...`）立即 resolve，不悬挂、无泄漏。
- `SubscribeAsync` / `UnsubscribeAsync` 是显式的尽力而为变体：写帧即返回（原 fire-and-forget 语义），随后立即发布仍可能与订阅注册竞速。
- 自动重连的内部重订阅走 Connect 帧的订阅列表（`resumeSubscriptions`），不经过等待路径，不存在接收循环自锁；`WithAutoSubscribe` 同样随 Connect 建立。

```go
// 返回后另一连接的 publish 一定不会早于本订阅生效
if err := client.Subscribe("chat.general"); err != nil { ... }

// 尽力而为：不等待 Ack
if err := client.SubscribeAsync("chat.general"); err != nil { ... }
```

与等待版 `RPC` / `Presence` / `Survey` 一样，`Subscribe` / `Unsubscribe` 的等待发生在调用方 goroutine：**不要**在 `OnMessage` 等收包回调里同步调用。

## 带数值码的断连错误

服务端主动断连时会下发带数值断连码（3000、3500-3516）的通知：WebSocket 路径走 close frame，gRPC / QUIC 路径走 `DISCONNECT_ERROR` 信封的 `metadata.disconnect_code`（QUIC 同时用 application error code 携带该数值）。SDK 把这些路径统一为 `*DisconnectError`，可用 `errors.As` 取出：

```go
client.OnError(func(err error) {
    var de *messageloopgo.DisconnectError
    if errors.As(err, &de) {
        fmt.Printf("disconnected: code=%d reason=%s\n", de.Code, de.Reason)
    }
})
```

## 连接事件与 resumed

`OnConnectedEvent(func(messageloopgo.ConnectedEvent))` 在每次 `Connected` 握手成功时触发一次（新连与重连都是，PRR-14）：事件的 `SessionID` 是本次会话 ID，`Resumed` 取自 `Connected.resumed`——true 表示服务端恢复了上一个会话（订阅与恢复状态随之延续），false 表示新建了会话。`OnConnected` / `OnReconnected` 的原签名与行为不变，事件回调在其之外额外触发。

```go
client.OnConnectedEvent(func(ev messageloopgo.ConnectedEvent) {
    if ev.Resumed {
        log.Println("resumed session:", ev.SessionID)
    }
})
```

## 手动重连与 Redirect

只有 SDK 的**自动重连**路径会消费挂起的 `Redirect` 信封（S1M-06）：该次重连至少等待 `retry_after_ms`，且在 endpoint 与当前连接同 scheme 时改拨一次 endpoint（原地址不会被覆盖，下次重连自动回到原地址）。应用**手动**发起的重连（自行 `Close()` / `Connect()`）不消费 `Redirect`：既不等待 `retry_after`，也不会改拨 Redirect 的 endpoint——拨的始终是原地址。

## 按位点去重（可选）

`Dial(..., messageloopgo.WithDedupeByPosition())` 开启按投递位点的去重（PRR-14，默认关闭）。开启后，每条带位点的 `publication`（含攒批帧内逐条）按三元组 `(stream_epoch, channel, offset)` 去重——这是服务端 at-least-once 投递的位点键，不是 `Message.id`（id 是 `<channel>-<offset>`，epoch 重置后会重复）。同一 epoch 内某频道 offset 不高于已投递最高水位即视为重复并抑制，乱序或重投只投一次；transient 消息无位点，不去重。已见集合是进程内存中每 `(epoch, channel)` 一个高水位条目（有界），不跨进程持久化，也不在重连时清空——resume 后对已见 offset 的重放同样会被去重；相应地，对已投递过位点的频道做显式全量重恢复（`WithFresh` / `WithRewind`）也会被抑制。

## 恢复订阅

恢复走流式：Connect / Subscribe 先收到 Ack，再按频道收到 `replay=true` 的 `Publication`（与 live 消息走同一条 `OnMessage` 路径），最后收到 `RecoverComplete`。游标（用于下次重连）只从 `RecoverComplete.position` 与 live `Message.position` 更新，恢复放心用 `Position(epoch, lastOffset)` 构造：

```go
// 从已知 offset 之后继续（cursor 是 resume hint）
if err := client.SubscribeWith("chat.recover", messageloopgo.WithRecover(messageloopgo.Position("ep", 42))); err != nil {
    panic(err)
}

// 无提示恢复：recover=true，不带 cursor，服务端从自身记录的 delivered 位置继续（无则 skip）
if err := client.SubscribeWith("chat.nohint", messageloopgo.WithRecover(nil)); err != nil {
    panic(err)
}

// 显式从头：fresh=true，重放整个历史
if err := client.SubscribeWith("chat.fresh", messageloopgo.WithFresh()); err != nil {
    panic(err)
}

// 最近 N 条（新订阅无恢复位点时生效），回放完进入实时
if err := client.SubscribeWith("chat.recent", messageloopgo.WithRewind(20)); err != nil {
    panic(err)
}

// 某时刻之后（Unix 毫秒），回放完进入实时
if err := client.SubscribeWith("chat.since", messageloopgo.WithSinceTime(1700000000000)); err != nil {
    panic(err)
}
```

没有「offset 0 = 从头」：需要从头就用 `WithFresh()`。`WithRewind` / `WithSinceTime` 只对没有恢复位点的订阅生效（位点优先、fresh 优先），二者互斥；`rewind` 超过恢复上限会被钳制并在 `RecoverComplete` 标记 `truncated`。

## 服务端发起的订阅变更与 SubRefresh

- `OnSubscribedChange(func(messageloopgo.SubscriptionChange))`：Server API 代订/代退订或 SubRefresh 吊销时触发（`reason` 为 `SERVER_API` 或 `ACL_REVOKED`）；客户端自己发起的 subscribe/unsubscribe 只走各自的 ack，不触发该回调。
- `SubRefresh(ctx, []messageloopgo.SubRefreshItem{{Channel, Token}})`：逐频道送刷新后的 token 重过授权后端；返回的 ack `Revoked` 只列被代理明确拒绝的频道，后端故障不吊销（以 `PROXY_ERROR` 顶层错误上报，订阅保留）。

## Presence

```go
client.OnPresence(func(ev messageloopgo.PresenceEvent) { ... })                       // join/leave/update
client.OnPresenceSnapshot(func(snap messageloopgo.PresenceSnapshot) { ... })          // Connected/Ack 快照
snap, err := client.Presence(ctx, "room.x")                                            // 主动查询
snap, err := client.UpdatePresence(ctx, "room.x", map[string]string{"typing": "1"})   // 更新自己的成员数据
```

Connect 后的 presence 快照是独立的 `Presence` 信封；`SubscribeAck.presence` 快照在状态写回后触发 `OnPresenceSnapshot`；`Presence(ctx, channel)` 返回同 id 快照并再触发一次该回调。事件 `action` 为 `JOIN`/`LEAVE`/`UPDATE` 枚举，成员带自定义 `data`；`UpdatePresence` 整体覆盖本会话在精确频道的成员数据（无需退出重进），成功返回更新后的新快照。

## Survey

```go
answers, err := client.Survey(ctx, "chat.x", reqMsg, 2*time.Second)
// a.SessionID / a.UserID（metadata.entries["user_id"]）/ a.Payload / a.Error

client.OnSurvey(func(requestID string, req *Message) (*Message, error) { ... })                    // 旧签名
client.OnSurveyRequest(func(requestID, channel string, req *Message) (*Message, error) { ... })    // 新签名（带频道）
```

`Survey` 按 `request_id` 收回 `SurveyResult`；同步拒绝（如 `SURVEY_DISABLED`）与异步 worker 失败以顶层 Error 返回。`timeout<=0` 由服务端策略决定。旧 `OnSurvey` 签名不变；无 handler 时默认 echo 请求 payload。

## 服务端 Ping

SDK 收到服务端 Outbound `Ping` 会立即以同 id 的 Inbound `Pong` 应答并计为存活证据。开启 `server.heartbeat.ping_interval` 必须使用本版本 SDK。

## 收包回调限制

`RPC` / `Survey` / `Presence` 会阻塞等待接收循环，**不要**在 `OnMessage` / `OnPresence` / `OnPresenceSnapshot` / `OnSurvey` / `OnSurveyRequest` 里同步调用它们；需要时另起 goroutine。

## 测试

```bash
cd sdks/go
go build ./...
go test -race ./...
go vet ./...
```
