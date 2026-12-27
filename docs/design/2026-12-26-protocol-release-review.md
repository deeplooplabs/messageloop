# MessageLoop 协议发布前审查

| 字段 | 值 |
| --- | --- |
| 状态 | Draft（待评审）。本文只做审查，未修改任何生产代码 |
| 日期 | 2026-12-26 |
| 基线 | `main` @ `9d7b7fe`。文中行号以该提交为准 |
| 范围 | `proto/messageloop/{client,shared,proxy,server}/v2` 下 5 个 `.proto` 与 `docs/protocol.md`，逐条对照服务端实现和两套官方 SDK；§9 另与主流消息平台做能力覆盖对照 |
| 兼容性 | 不要求向后兼容，这是项目在内测阶段的整体立场。建议本文列出的破坏性修改攒成一次服务端与两套 SDK 的协同发布，一次改到位 |
| 关联 | [百万并发连接集群设计](2026-12-26-million-connection-cluster.md)（下称“集群设计”；2026-12-26 评审通过，实施中）：已裁决本文的 P0-1、P0-3；其 §3.7 占用的字段号已随 S1M-05 进入工作区，见 §5 · [Delivery Offset Semantics](delivery-offset-semantics.md) · [Session Ownership Reliability](session-ownership-reliability.md) |
| 评审入口 | 需要裁决的决策集中在 [§10](#10-评审重点需要裁决的决策)；与主流平台的能力覆盖对照在 [§9](#9-能力覆盖对照与主流消息平台) |

## 1. 结论

**不建议按现状对外发布。**

协议骨架是完整的：信封、会话恢复与位点、命名空间、错误分级都有明确设计，并且大体已经落地（§8）。问题集中在四类：

1. **线上的字段与实际行为不符。** 名为幂等键的字段不幂等，名为协商的字段只是回显，注释承诺回带的字段没有回带，注释说是消息 ID 的字段其实是请求 ID。
2. **调用方无从得知的结果。** Server API 的 `Publish` 部分失败不可见；服务端发起的订阅变更和吊销对客户端不可见；异步 survey 失败无法关联到请求。
3. **规范缺章。** 顺序与投递保证、限制值、断连信封、JSON 编码规则都没有写；`docs/protocol.md` 另有 20 处与实现不符。
4. **能力覆盖有缺口。** 与主流实时推送平台对照（§9），核心能力的格式已经覆盖；缺口集中在四处：消息没有服务端盖章的发布者身份和时间，历史只能按位点回放，presence 成员没有自定义数据，没有幂等发布。其中只有发布者身份必须在发布前定。

分级：

| 级别 | 数量 | 含义 |
| --- | --- | --- |
| P0 | 9 | 发布后成为不可逆契约，或属安全问题。发布前必须处理（§3） |
| P1 | 28 | 线上字段的新增、删除、改型，或规范缺口。发布后再修就是破坏性变更（§4） |
| P2 | 17 | 清理项与 SDK 侧缺口，不阻断发布（§6） |
| DOC | 20 | `docs/protocol.md` 勘误（§7），另 7 处其他文档同步项见 P2-12 |

## 2. 审查方法

- 逐行阅读 5 个 `.proto` 和 `docs/protocol.md`，再读服务端的对应实现：`internal/session`（client、session、hub、heartbeat、namespace、takeover）、`internal/runtime`（recover、node、broadcast_batcher、cluster_resume、cluster_commands）、`internal/serverapi`、`internal/proxy`、`internal/wire`、`pkg/transport/{ws,grpc,quic,kcp,framing}`、`pkg/topics`。
- 三项并行调研（Server API、Proxy、两套 SDK 对协议字段的实际使用）的结论，写入前都对着源码复核过。文中引用的位置全部按基线重新核对。
- JSON 线格式是实测的：在仓库外用 `protocol` 模块跑了一个临时程序，验证 protojson 的输出与接受范围（结果见 P1-22）。临时程序已删除。
- `buf lint`（STANDARD）在基线上通过。
- 能力对照（§9）引用的其他平台字段与参数，按官方文档逐项核实：Ably、Pusher、PubNub、Centrifugo、Socket.IO、NATS JetStream、MQTT 5（OASIS 规范）、Kafka，来源见 §9.6。
- **与并行实施的关系**：审查期间工作区已有 S1M-01、02、03、05 的改动（尚未提交）。与本文相关的三处：`service.proto` 加入了 `redirect = 20`、`presence_batch = 21`、`Connect.cell_id = 8`、`Connected.cell_id = 6`；`internal/wire/disconnect.go` 与两套 SDK 加入了 3515、3516；`docs/protocol.md` 补了这两行。这些改动没有触及本文的任何结论：排空仍然是 3503（`internal/runtime/node.go:289`，S1M-15 未做），`caps` 的两个字段仍在。
- **行号偏移**：本文行号按基线。上面三处改动让这几个文件在当前工作区里有偏移，对照时以消息名和字段名为准：

  | 本文引用（基线） | 当前工作区 |
  | --- | --- |
  | `service.proto:70`、`:75`、`:78`（`caps`、`Connected.subscriptions`、`accepted_caps`） | `:72`、`:78`、`:81` |
  | `service.proto:112-118`（`Unsubscribe`） | `:116-122` |
  | `service.proto:149`（`PublishAck.id`） | `:172` |
  | `service.proto:153-160`（`Message`） | `:176-183` |
  | `service.proto:242`（`PresenceEvent.action`） | `:265` |
  | `sdks/go/disconnect.go:38-50` | `:47-59` |
  | `docs/developer/02-configuration.md:512`、`:559-562` | `:511`、`:558-561` |

- **没有做的**：端到端运行。P1-11（resume 的可用窗口）是从代码路径推出的，没有起服务验证；P0-1 的依据是服务端下发点与 SDK 判定点两处代码。

## 3. 发布阻断项（P0）

### P0-1　停机下发 3503，SDK 永不重连

- 现状：`Node.Shutdown` 对全部连接下发 `DisconnectForceNoReconnect`（3503）（`internal/runtime/node.go:286-289`）。Go 和 TS SDK 都把 3503 判为终态并退出重连循环（`sdks/go/disconnect.go:38-50`、`sdks/go/client.go:2332-2334`、`sdks/ts/src/client/disconnect.ts:38-44`、`sdks/ts/src/client/client.ts:931-934`）。`docs/protocol.md:547` 把“shutdown drain”明确写成了 3503 的用例。
- 影响：每次例行重启或滚动发布后，一整个节点的 SDK 客户端保持断开，除非应用层自己重连。
- 与集群设计的关系：集群设计 §3.3 已裁决排空协议——发 `Redirect{DRAIN, retry_after_ms}` 后以 3516 `ServerDraining` 关闭，3515 / 3516 都不是终态，3503 只保留给 Server API 的显式强制断开。本文不重裁，只补三点：
  1. 进度：S1M-05 已把 3515、3516 和 `Redirect` 信封放进工作区，两套 SDK 的码表也已同步，且这两个码不在终态列表里。排空本身还没有切换，`internal/runtime/node.go:289` 仍是 3503，要等 S1M-15。
  2. 这是协议对外发布的前置依赖：至少要等排空码从 3503 换掉（D1）。
  3. 断连码表有四处副本（`internal/wire/disconnect.go`、`protocol` 包、`docs/protocol.md`、两套 SDK）。集群设计已列，修订时四处同改。

### P0-2　`Publish.idempotency_key` 没有实现

- 现状：生产代码没有任何引用。`internal/session/phase_a_audit_test.go:11-43` 的测试名就是 `TestAudit_IdempotencyKeyIgnored_PublishTwice`，断言“忽略 key 并发布两次”。两套 SDK 也都不设置它。
- 背景：这是有意预留。`docs/design/v1.0-platform-gaps.md:1399` 与 `ROADMAP.md:205` 都写明“v1.x 预留，服务端忽略”。问题在于协议文件和协议文档里没有任何地方说明它当前无效。
- 影响：对外发布后，使用者会按字段名假设“同 key 至多发布一次”，得到的是重复消息。
- 建议：见 D2。

### P0-3　`caps` 协商是假的

- 现状：`Connected.accepted_caps` 直接等于 `connect.caps`（`internal/session/client.go:762`），不校验，也没有能力闭集。两套 SDK 从不读写这两个字段。
- 影响：客户端声明任何能力都会被“接受”。
- 与集群设计的关系：集群设计 §3.7 已裁决“不引入 caps 协商”，需要带内指引的路径统一走 `Redirect`。本文建议据此删除 `Connect.caps` 与 `Connected.accepted_caps`（D3）。

### P0-4　请求关联 ID 的契约有破损

三件事叠在一起：

1. **异步 survey 失败无法关联。** 同步拒绝的错误帧回显请求 ID；worker 里的异步失败（集群范围超限、内部错误）用 `MakeOutboundMessage(nil)` 构造，信封 ID 是新 UUID（`internal/session/client.go:1694-1703`）。Go SDK 的 `deliverSurveyError` 先按非空 ID 查 pending 表，查不到直接返回，“只有一个 survey 在飞时兜底”的分支永远走不到（`sdks/go/client.go:2223-2252`）。该 survey 只能等本地超时。TS SDK 同样按信封 ID 匹配。
2. **一次请求对应多帧同 ID。** 一次 connect 会产生被拒频道的 `error`、`connected`、恢复失败的 `error`、若干 `presence`、回放 `publication`、每个频道一个 `recover_complete`，全部带同一个 ID。文档只写了一句“ID 会回显到对应的响应里”（`docs/protocol.md:60`）。
3. **服务器主动帧的 ID 是随机 UUID。** `publication`、`gap_notice`、`presence_event`、服务端 `ping`、下发的 `survey_request` 都如此（`internal/session/client.go:953-968`、`internal/runtime/node.go:1774-1776`）。它不是消息 ID，不能用于去重。回放帧是例外，带的是触发它的请求 ID（`internal/runtime/recover.go:280`）。

建议见 D4、D5。

### P0-5　代理钩子的身份字段语义不一致，且缺租户信息

四个钩子都只有 `session_id`、`channel`、`username` 三个字段（`proto/messageloop/proxy/v2/proxy.proto:105-132`），而 `username` 填的值不同：

| 钩子 | `username` 的实际内容 | 位置 |
| --- | --- | --- |
| `OnConnected` | `connect.client_id` | `internal/session/client.go:638-641` |
| `OnSubscribed` | user ID | `internal/session/client.go:1377-1381` |
| `OnUnsubscribed` | user ID | `internal/session/client.go:1465-1469` |
| `OnDisconnected` | user ID | `internal/session/session.go:589-592` |

另有三点：

- 任何钩子都不带 namespace、client_id、client_type；`OnDisconnected` 不带断连码和原因。多租户后端无法区分租户。
- 钩子没有专门的方法名。`OnSubscribed` 走 `subscribe` 路由，`OnUnsubscribed` 走 `unsubscribe` 路由，`OnDisconnected` 走 channel 为空的 `disconnect` 路由（`internal/session/client.go:1376`、`:1463`、`internal/session/session.go:585`）。一个 `channel: "*", method: "*"` 的宽路由会同时收到钩子和 RPC。只有 `OnConnected` 发给鉴权代理。
- connect 时的初始订阅和跨节点恢复不触发 `OnSubscribed`；`SubRefresh` 吊销不触发 `OnUnsubscribed`。

建议见 D6。

### P0-6　HTTP 代理请求没有方法判别信息

- 现状：每个方法都把请求的 protojson POST 到配置里的同一个 endpoint，方法名只进日志，不进路径也不进请求头（`internal/proxy/http.go:144`、`:430-441`）。`SubscribeAcl` 与 `PublishAcl` 的请求体字段完全相同（channel、token、user_id、session_id），`OnConnected` 与 `OnDisconnected` 亦然（session_id、username）。
- 影响：单 endpoint 的 HTTP 后端无法区分收到的是哪种调用。
- 建议见 D7。

### P0-7　内部错误文本直接发给客户端

客户端协议侧，带原始 `err.Error()` 上线的路径：

| 路径 | 码 | 位置 |
| --- | --- | --- |
| 任何非断连错误的兜底 | `INTERNAL_ERROR` | `internal/session/client.go:240-248` |
| 鉴权代理调用失败 | `AUTH_ERROR` | `internal/session/client.go:412-423` |
| survey 计数或执行失败 | `INTERNAL_ERROR` | `internal/session/client.go:1717`、`:1728` |
| 历史读取失败 | `RECOVER_FAILED` | `internal/runtime/recover.go:487-493` |

- 鉴权那条最重：`HTTPStatusError.Error()` 会把后端响应体原样拼进去，上限 4 MiB（`internal/proxy/http.go:63-68`），而且发给了尚未通过认证的连接。
- Server API 侧没有状态码映射：broker、presence、survey 的 Go 错误原样 `return`，gRPC 映射为 `Unknown` 并带原文（`internal/serverapi/api_handler.go:159-162`、`:177-180`、`:399-402`、`:475-478`）。
- 其余代理路径已经用固定模板处理过，这里是漏网。
- 建议见 D8。

### P0-8　Server API `Publish` 的部分失败对调用方不可见

- 现状：`PublishResponse` 是空消息（`proto/messageloop/server/v2/api.proto:50`）。单条出版物失败——ACL 拒绝、频道越权、会话不存在、payload 无法编码、目标为空——只计数和记日志；只有全部尝试都失败才返回 `Internal`（`internal/serverapi/api_handler.go:61-66`、`:136-139`）。
- 影响：发布 100 条、失败 99 条，RPC 返回成功。调用方也拿不到已入历史消息的 position。
- 建议见 D9。

### P0-9　`docs/protocol.md` 与实现脱节

完整勘误见 §7。影响最大的是 JSON 示例里的 64 位整数写成了数字，服务端实际输出字符串：`"offset":"42"`、`"time":"1735200000123"`、`"connected_at":"1735200000000"`。照着示例实现的客户端会把 offset 当数字处理。

## 4. 发布前应修（P1）

### 4.1　客户端协议

| ID | 问题 | 位置 | 建议 |
| --- | --- | --- | --- |
| P1-1 | 频道语法没定稿：topic 段没有字符集和长度限制；内嵌 `*`（如 `a*b`）被 `IsWildcard` 判为通配，语义未定义 | `pkg/topics/matcher.go:39-41`、`:119-132`；`pkg/topics/namespace.go:19` | 发布后无法再收紧，现在定稿（D10） |
| P1-2 | `PresenceEvent.action` 是 string | `service.proto:242` | 改 enum（D11） |
| P1-3 | 死字段与死信封 | 见下表 | 删除并 `reserved`（D21） |
| P1-4 | `Connected.subscriptions` 只回 channel，`ephemeral` 恒为 false，与 proto 注释“必须带回 ephemeral”相悖 | `service.proto:75`、`internal/session/client.go:1826-1837` | 回填。Go SDK 用服务端回写覆盖本地状态（`sdks/go/client.go:765`），resume 后 ephemeral 订阅会变成非 ephemeral |
| P1-5 | 服务端发起的订阅与退订对客户端不可见 | `internal/runtime/cluster_commands.go:309-328` | 新增 outbound 通知信封（D12） |
| P1-6 | `SubRefresh` 不带 token；代理拒绝和后端故障都直接吊销订阅；客户端收不到通知，ack 为空 | `internal/session/client.go:1549-1606` | 重定语义（D13） |
| P1-7 | `PublishAck.id` 的注释写“消息 ID”，实际是请求 ID 回显；`Message.id` 的规则无处可查 | `service.proto:149`、`internal/session/client.go:1278`、`:1297`、`internal/session/hub.go:41-59` | 更正注释并写入文档（D14） |
| P1-8 | 定向会话投递的 `Message`：`channel` 为空、无 position、metadata 被丢弃 | `internal/serverapi/api_handler.go:96-100` | 补齐 metadata；文档写明两种形态 |
| P1-9 | `Message` 没有原始发布时间戳。信封 `time` 是发送时间，回放时是回放时间 | `service.proto:153-160` | 增加 `publish_time`（D15） |
| P1-10 | 批量操作里的单条失败不标明对象：订阅被 ACL 拒绝的错误只有一句“subscribe denied by ACL rule” | `internal/session/client.go:911-915` | `Error.metadata` 带 `channel`（D16） |
| P1-11 | resume 的可用条件没有定义；resume 不成功时服务端采纳客户端传入的 `session_id` | `internal/session/session.go:492-599`、`internal/session/client.go:560-564` | 见下（D17、D18） |
| P1-12 | 未知或空信封直接 3501 断连；connect 之前的任何帧是 3500 | `internal/session/client.go:296-299`、`:258-260` | 见下（D19） |

P1-3 的清单：

| 字段或信封 | 证据 |
| --- | --- |
| outbound `survey_reply`（`OutboundMessage` 第 13 号） | 服务端从不构造 `OutboundMessage_SurveyReply`；Go SDK 注释称之为“legacy server echo”并忽略 |
| `SubscribeAck.error` | 从不设置。`RECOVER_FAILED` 走 `recover_complete.error` 和顶层 `error` |
| `SubscribeAck.recover` 的 `RECOVER_STATE_FAILED` | 从不发出，文档也只列 NONE、PENDING、SKIPPED |
| `RpcReply.request_id` | 两套 SDK 都按信封 ID 关联 |
| `InboundMessage.time` | 服务端只在重构 Subscribe 消息时原样拷贝（`internal/session/namespace.go:145`），不读取 |
| `UserInfo` 的 `username`、`token`、`client_type`、`client_id` | 服务端只读 `id` 和 `namespace`（`internal/session/client.go:435-438`） |
| `RPCResponse.id` | `FromProtoReply` 不映射该字段（`internal/proxy/proxy.go:93-106`） |
| `legacy_presence_channel` | 在 `<channel>/__presence` 上发布另一套 JSON 格式（`internal/runtime/node.go:1416-1418`、`:1506`、`:1541`）。内测期的 legacy 开关，发布后就是永久的第二套线上格式 |

P1-11 展开：

- 服务端一旦观察到连接断开（读错误、空闲超时、客户端主动关闭），读循环退出时调用 `Session.Close`，删除订阅、presence、Hub 条目和集群会话状态（`pkg/transport/ws/handler.go:75` → `internal/session/takeover.go:96-111` → `internal/session/session.go:492-599`）。
- 因此 `resumed: true` 只在两种情况出现：(a) 旧连接在服务端视角仍然存活，走同节点接管；(b) 集群模式下旧节点没有正常关闭（崩溃、kill -9），且租约未过期（`internal/runtime/cluster_resume.go:39-45`）。租约 TTL 默认 600 s，随心跳配置缩小（`internal/runtime/node.go:953-969`）。
- 页面刷新、客户端正常关闭、网络切换后重连，拿到的都是新会话（`resumed: false`）。SDK 靠客户端自己保存的订阅和 cursor 补回消息，不依赖这条路径。
- resume 不成功时，只要连接通过了认证，服务端就把客户端传入的 `session_id` 作为新会话的 ID（`internal/session/client.go:560-564`）。session ID 会出现在 presence 快照里，Server API 也按它寻址，等于允许客户端自选 ID。
- 文档对以上全部没有说明。

P1-12 展开：实测未知信封成员、只有 `{"id":"1"}` 的帧、以及 `{"id":"1","ping":null}` 都能解码成功但 envelope 为空，随后 3501。一个字段写成 null 的客户端 bug 会直接断连，而语法错误的 JSON 只是软错误。connect 前发 `ping` 得到的是 3500（“invalid token”），没有错误帧。

### 4.2　Server API

| ID | 问题 | 位置 | 建议 |
| --- | --- | --- | --- |
| P1-13 | `GetHistory` 不返回截断、gap、是否还有更多。broker 算出了 `Truncated` 和 `Gap`，handler 只取 `Pubs()`；被裁剪或过期的历史看起来就是“空” | `internal/serverapi/api_handler.go:474-496` | 加 `next_since`、`has_more`、`gap`（D20） |
| P1-14 | `GetPresence` 静默截断到 256，响应里没有 `occupancy` 和 `truncated` | `internal/serverapi/api_handler.go:421-433`、`api.proto:121-123` | 与客户端快照同形 |
| P1-15 | `Survey` 看不到未应答者：没回答的 session 不出现在结果里，没有“询问了 N 个”；集群内某节点失败时产生一条 `session_id` 为空的 `SurveyResult` | `internal/runtime/node.go:1134-1139`、`internal/survey/survey.go:117-160` | 加询问数 |
| P1-16 | `Disconnect.code` 未校验，原样下发；WebSocket 关闭帧只有 16 位 | `internal/serverapi/api_handler.go:229-232` | 校验取值范围 |
| P1-17 | 服务端发起的订阅不检查目标会话自身的 namespace，不受 `max_subscriptions_per_client` 约束，也不触发 `OnSubscribed` 钩子 | `internal/runtime/cluster_commands.go:309-328` | 与客户端路径对齐，或在文档里写明差异 |
| P1-18 | `add_history` 默认 false 表示不入历史；客户端 `transient` 默认 false 表示入历史，方向相反 | `internal/runtime/node.go:823-833`、`internal/session/client.go:1256` | 至少在 proto 注释和文档里写明 |

### 4.3　规范缺口

以下是 `docs/protocol.md` 必须有、现在完全没有的内容。条目里的现状描述可以直接作为文档素材。

#### P1-19　顺序与投递保证

- 出站队列分两条 lane：Control（深 32）与 Data（深 256），始终优先取 Control（`internal/session/session.go:207-216`、`:258-266`、`:711-731`）。`publish_ack`、`subscribe_ack`、`error`、`pong`、`recover_complete` 是 Control；`publication`、`rpc_reply`、`survey_*`、`presence*` 是 Data。所以控制帧可以越过已排队的 `publication`；`publish_ack` 与自己那条消息的先后没有保证。
- 同一 handler 内的帧按序写出（`Send` 等待写确认）；并发发送者之间只有同类有序。
- 同频道的 `publication` 有序。开启攒批后一帧可含同频道多条消息（`internal/session/hub.go:389-392`），始终不会跨频道合批。
- 投递语义是至少一次：写超时的订阅者不推进已投递位点，恢复时会重发（`internal/session/hub.go:30-39`、`:625-627`）。
- 去重键是 `(stream_epoch, channel, offset)`，不是 `Message.id`。后者格式是 `<channel>-<offset>`（`internal/session/hub.go:41-46`），epoch 重置后会重复；transient 消息的 ID 是随机 UUID（`:54-59`），没有位点。
- transient 消息不入历史、不恢复、不推进已投递位点。

#### P1-20　限制值

默认值如下，均可部署调整：

| 项 | 默认 | 位置 |
| --- | --- | --- |
| 单帧上限（入站与出站，按各自编码后的字节数计） | 64 KiB | `internal/runtime/defaults.go:8`、`internal/session/session.go:783-785` |
| gRPC 客户端监听器的接收上限 | 同 `max_message_size` | `cmd/server/runtime.go:44-50` |
| 单次 Connect 或 Subscribe 请求的恢复条数（所有频道共享） | 1000 | `internal/runtime/defaults.go:17` |
| Server API `GetHistory` 的 `limit` 默认值（没有上限钳制） | 1000 | `internal/stream/defaults.go:5` |
| presence 快照条数 | 256 | `internal/occupancy/defaults.go:7` |
| survey 单条应答与整个结果 | 4 KiB 与 256 KiB | `internal/survey/defaults.go:9`、`:15` |
| survey 超时 | 钳制到 [100 ms, min(策略上限或 5 s, 10 s)] | `internal/survey/defaults.go:18-27` |
| RPC 超时 | 30 s | `config-example.yaml:39` |
| 空闲超时与服务端 ping | 300 s，ping 默认关闭 | `config-example.yaml:28-31` |
| 攒批 | 32 条、16 KiB、8 ms；本地订阅者达到 256 才启用；默认关闭 | `internal/config/config.go:239-243` |
| WebSocket 与 gRPC 的写出超时 | 10 s | `pkg/transport/ws/server.go:36`、`pkg/transport/grpc/transport.go:24` |
| 频道名长度 | 无限制 | — |

#### P1-21　断连通知的承载

- WebSocket 用关闭帧，code 加 reason；code 0 映射为 1000（`pkg/transport/ws/transport.go:124-133`）。
- gRPC、QUIC、KCP 没有关闭帧，先发一帧 `DISCONNECT_ERROR` 信封：`error.code` 是 `DISCONNECT_ERROR`，`type` 是 `transport_error`，`message` 是原因文本，数值码在 `metadata.disconnect_code`（`pkg/transport/framing/framing.go:174-193`）。QUIC 另以 application error code 携带数值码（`pkg/transport/quic/transport.go:81-83`）；KCP 只有信封（`pkg/transport/kcp/transport.go:66-83`）；gRPC 发完后以 OK 结束流（`pkg/transport/grpc/handler.go:86-91`）。

#### P1-22　JSON 编码规则

以下均为实测，配置在 `protocol/marshaler.go:100-108`：

- 字段名输出 proto 原名（snake_case）；输入 snake_case 与 lowerCamelCase 都接受。
- 64 位整数输出为字符串，输入数字与字符串都接受。涉及 `time`、`Position.offset`、`PresenceEvent.gen`、`PresenceInfo.connected_at` 等全部 64 位字段。
- 默认值不输出：`replay: false`、`truncated: false`、`resumed: false`、`ephemeral: false` 在线上是缺字段，不是 `false`。
- 未知字段丢弃。未知信封成员也丢弃，结果就是 P1-12 的空信封。
- `payload.json` 必须是 JSON 对象。数组与标量解码失败，返回 `BAD_REQUEST`、`client_error`、“Failed to decode message”；要发数组或标量用 `text`。
- JSON 数字按 double 处理，超过 2^53 的整数在入口就丢精度（实测 `9007199254740993` 变成 `9.007199254740992e+15`）。
- 没有数据的 `payload: {}` 可以发布，订阅者收到 `"payload":{}`。
- WebSocket 协商到 `messageloop+proto` 时用二进制帧，其余用文本帧；客户端不提供子协议时按 JSON 处理。

#### P1-23　KCP 传输

`docs/protocol.md:5` 只列了 WebSocket、gRPC、QUIC。KCP 监听器（`transport.kcp.addr`）存在，Go SDK 也有接入（`sdks/go/kcp.go`）。线上格式与 QUIC 相同：TLS 之上的 4 字节大端长度前缀帧，编码由 ALPN 协商；首流需在 10 s 内打开，TLS 握手 10 s 超时（`pkg/transport/kcp/handler.go:23-28`、`pkg/transport/kcp/transport.go:17-21`）。FEC 分片数需要两端一致（`config-example.yaml:119-120`）。

#### P1-24　错误码表漂移

- `NAMESPACE_REQUIRED` 与 `NAMESPACE_MISMATCH` 已在生产路径发出（`internal/session/namespace.go:42`、`:55`），也写进了 `docs/protocol.md:517-518`，但 `errors.proto` 的注释表和 `error_codes_test.go:20-47` 的清单都没有它们。该测试自称守护“唯一码表”。
- `RATE_LIMITED` 写成“发布限速”，实际 survey 也用（`internal/session/client.go:1641`、`:1645`）。
- `POLICY_DENIED` 写成“被频道策略阻止”，实际只在 presence query 路径发出（`internal/session/client.go:1898`）。
- `INTERNAL_ERROR` 的 `message` 会带内部错误文本（P0-7）。

#### P1-25　版本演进规则

`connect.version` 只校验主代际（`internal/wire/version.go:19-23`），minor 与 patch 的含义没有定义，客户端也无从得知服务端版本。新信封类型只能在服务端先升级的前提下加入：旧服务端遇到新信封是 3501。发布后每加一个信封都要引用这条规则，所以现在就要写下来，并与 D19 一起定。

### 4.4　与主流平台对照后新增的缺口

对照的口径与完整矩阵见 §9。以下是对照之后新发现的格式缺口，三项比照的都是 Ably、PubNub、Centrifugo 已经具备的线上字段。

| ID | 问题 | 位置 | 建议 |
| --- | --- | --- | --- |
| P1-26 | `Message` 没有发布者身份。服务端在发布路径上持有 user、client、session，但不附加；`Metadata` 由发布者自填，客户端可以伪造“发送者” | `service.proto:153-160`、`internal/session/client.go:1197` | 服务端填写的 `client_info`（D23） |
| P1-27 | 历史只有两种回放方式：`fresh` 是全部，`cursor` 是按位点。没有最近 N 条，没有按时间；客户端不能不订阅就读历史；Server API 的 `GetHistory` 只有 `since` 加 `limit`，升序 | `internal/runtime/recover.go:345-388`、`internal/stream/broker.go:273`、`internal/stream/broker_memory.go:509-519` | `Subscription` 增加 `rewind` 与 `since_time`（D24） |
| P1-28 | presence 成员没有自定义数据，动作只有 join 与 leave | `service.proto:226-245` | 成员数据与 `UPDATE` 动作（D25） |

P1-27 展开：

- IM 进入会话的典型流程是“订阅、拉最近 20 条、从该处续传”。现在只有两条路：`fresh=true` 从头回放，单次上限 1000 条；或者带着已知的 `cursor`。新客户端两者都没有，恢复直接被跳过（`internal/runtime/recover.go:384-387`）。
- 仓库自带的 chatroom 示例也绕不开。`/history [n]` 的意图是最近 n 条（`_examples/chatroom/cmd/goclient/main.go:12`），实现是后端转调 Server API 的 `GetHistory(since=0, limit=n)`（`_examples/chatroom/cmd/backend/main.go:193`），而两种 broker 都从最旧一条开始升序取前 n 条（`internal/stream/broker_memory.go:509-519`、`pkg/redisbroker/history.go:41`）。示例的 `/stats` 把这批结果直接标成“last 5 messages”（`_examples/chatroom/cmd/backend/main.go:172-174`）。
- 按时间回放和回填时间戳都具备条件：发布时间已经存储（`internal/stream/broker.go:52`），Redis broker 的 offset 高位是毫秒时间戳（`pkg/redisbroker/history.go:139`、`:145`；memory broker 是稠密序号）。

## 5. 协议变更清单

字段号是建议值，已与集群设计 §3.7 核对：`OutboundMessage` 的 20（`redirect`）与 21（`presence_batch`）、`Connect.cell_id = 8`、`Connected.cell_id = 6` 已被占用，且已随 S1M-05 进入工作区。下表的新增从 22 起，删除项不与它们冲突。

| 文件 | 变更 | 建议处理 | 对应 |
| --- | --- | --- | --- |
| client `OutboundMessage` | 删除 `survey_reply` | `reserved 13` | P1-3 |
| client `OutboundMessage` | 新增 `subscribed` | 22 | P1-5 |
| client `OutboundMessage` | 新增 `unsubscribed` | 23 | P1-5 |
| client `OutboundMessage` | `presence` 改名 `presence_snapshot` | 字段号 15 不变 | P2-3 |
| client `Connect` | 删除 `caps` | `reserved 7` | P0-3 |
| client `Connected` | 删除 `accepted_caps` | `reserved 5` | P0-3 |
| client `Publish` | `idempotency_key` | 实现或 `reserved 6` | P0-2 |
| client `Message` | 新增 `publish_time`（Unix 毫秒） | 7 | P1-9 |
| client `Message` | 新增 `client_info`（`user_id`、`client_id`、`session_id`），服务端填写 | 8 | P1-26 |
| client `Subscription` | 新增 `rewind`（最近 N 条）与 `since_time`（Unix 毫秒） | 7、8 | P1-27 |
| client `PresenceInfo` | 新增 `data` | 5 | P1-28 |
| client `InboundMessage` | 新增 `presence_update` | 14 | P1-28 |
| client `Publish` | 新增 `exclude_self` | 7 | P2-13 |
| client `Unsubscribe` | `subscriptions` 改为 `repeated string channels` | 1 | P2-1 |
| client `SubscribeAck` | 删除 `error` | `reserved 5` | P1-3 |
| client `RecoverState` | 删除 `RECOVER_STATE_FAILED` | — | P1-3 |
| client `RpcReply` | 删除 `request_id` | `reserved 1` | P1-3 |
| client `InboundMessage`、`OutboundMessage` | 入站 `time` 删除或声明忽略；出站 `time` 保留并写明含义 | 2 | P1-3、P1-22 |
| client `PresenceEvent` | `action` 由 string 改为 `PresenceAction` enum | 2 | P1-2 |
| client `SubRefresh` | 重定形状 | 待 D13 | P1-6 |
| shared | `PresenceInfo` 下沉到 `shared.v2` | — | P2-2 |
| proxy | 四个钩子请求改为显式字段 | — | P0-5 |
| proxy | `UserInfo` 删除未使用的字段 | — | P1-3 |
| server | `Publication` 改名；`PublishResponse` 增加逐条结果 | — | P0-8、P2-2 |
| server | `GetHistoryResponse`、`GetPresenceResponse`、`SurveyResponse` 补字段 | — | P1-13 至 P1-15 |
| 全部 | 删除的字段一律 `reserved`；`buf breaking` 提到 `WIRE_JSON`，在首个对外 tag 上建基线 | — | P2-5 |

新增与改型部分的草案：

```protobuf
// 服务端发起的订阅变更（P1-5）
enum SubscriptionReason {
  SUBSCRIPTION_REASON_UNSPECIFIED = 0;
  SUBSCRIPTION_REASON_SERVER_API = 1;   // Server API 的 Subscribe / Unsubscribe
  SUBSCRIPTION_REASON_ACL_REVOKED = 2;  // SubRefresh 重新校验被拒
}
message Subscribed {
  repeated Subscription subscriptions = 1;
  SubscriptionReason reason = 2;
}
message Unsubscribed {
  repeated string channels = 1;
  SubscriptionReason reason = 2;
}

// Presence（P1-2、P1-28）
enum PresenceAction {
  PRESENCE_ACTION_UNSPECIFIED = 0;
  PRESENCE_ACTION_JOIN = 1;
  PRESENCE_ACTION_LEAVE = 2;
  PRESENCE_ACTION_UPDATE = 3;  // 成员数据变化
}
// PresenceInfo.data = 5；InboundMessage.presence_update = 14
message PresenceUpdate {
  string channel = 1;                    // 精确频道
  map<string, string> data = 2;
}

// 消息的发布者身份（P1-26）
// Message.client_info = 8；Server API 发布的消息不带
message ClientInfo {
  string user_id = 1;
  string client_id = 2;
  string session_id = 3;
}

// 历史回放方式（P1-27）
// Subscription.rewind = 7（最近 N 条，之后进入实时）
// Subscription.since_time = 8（该时刻之后的消息，之后进入实时）
```

```protobuf
// Server API Publish 的逐条结果（P0-8）
message PublishResponse {
  repeated PublicationResult results = 1;  // 与 PublishRequest.publications 一一对应
}
message PublicationResult {
  string id = 1;
  repeated TargetResult targets = 2;       // 每个实际尝试的目标一条
}
message TargetResult {
  oneof target {
    string channel = 1;
    string session_id = 2;
  }
  messageloop.shared.v2.Position position = 3;  // 入历史时有 offset
  messageloop.shared.v2.Error error = 4;
}

// 读接口的结果完整性（P1-13 至 P1-15）
message GetHistoryResponse {
  repeated HistoryPublication publications = 1;
  messageloop.shared.v2.Position next_since = 2;  // 下一页的 since
  bool has_more = 3;
  bool gap = 4;
  messageloop.shared.v2.GapReason gap_reason = 5;
}
message GetPresenceResponse {
  map<string, PresenceInfo> clients = 1;
  int32 occupancy = 2;
  bool truncated = 3;
}
message SurveyResponse {
  string request_id = 1;
  repeated SurveyResult results = 2;
  int32 asked = 3;  // 收到询问的 session 数
}
```

```protobuf
// 代理钩子的身份（P0-5）
message SessionIdentity {
  string session_id = 1;
  string user_id = 2;
  string client_id = 3;
  string client_type = 4;
  string namespace = 5;
}
message OnConnectedRequest { SessionIdentity identity = 1; }
message OnSubscribedRequest {
  SessionIdentity identity = 1;
  string channel = 2;
}
message OnUnsubscribedRequest {
  SessionIdentity identity = 1;
  string channel = 2;
}
message OnDisconnectedRequest {
  SessionIdentity identity = 1;
  uint32 code = 2;
  string reason = 3;
}
```

## 6. 清理项（P2）

| ID | 问题 | 位置 |
| --- | --- | --- |
| P2-1 | `Unsubscribe` 复用 `Subscription`：token、ephemeral、recover、cursor、fresh 在退订里没有意义，`UnsubscribeAck` 原样回显 | `service.proto:112-118` |
| P2-2 | 跨包重名与重复：`client.v2.Publication` 是投递批次，`server.v2.Publication` 是发布请求，同名异义；`PresenceInfo`、`SurveyRequest`、`SurveyResult` 在 client 与 server 两个包各有一份 | `service.proto`、`api.proto` |
| P2-3 | 信封字段 `presence` 实为快照，与 `presence_event` 并列 | `service.proto:53` |
| P2-4 | `service.proto` 的注释是中文，其余四个文件是英文；生成的 godoc 与 JSDoc 会原样带出 | `service.proto` |
| P2-5 | `buf.yaml` 的 `breaking` 只开 `FILE`，是最弱的一档 | `buf.yaml` |
| P2-6 | 编码偏好顺序不一致：WebSocket 的子协议列表把 JSON 排在前，QUIC 与 KCP 的 ALPN 把 protobuf 排在前。客户端同时提供两种时，不同传输拿到不同编码 | `pkg/transport/ws/handler.go:36-40`、`protocol/streamframe.go:31-33` |
| P2-7 | 断连码表：3510 没有定义；3506 至 3509 标为保留但没有触发点；3502 的注释还是 Centrifugo 的“认证超时”语义，实际只用于会话被抢占 | `internal/wire/disconnect.go:49-51`、`:73-98` |
| P2-8 | 出站帧超限时对该订阅者静默丢弃，只记日志和指标，不推进位点。成因是编码膨胀（JSON 订阅者的 binary 变 base64）和攒批合帧；批量帧整批丢弃 | `internal/session/session.go:783-785`、`internal/session/hub.go:565-582` |
| P2-9 | `SurveyReply` 同时带 `error` 和 payload 时，payload 是 JSON 则 error 被清掉，是 text 或 binary 则保留。两套 SDK 从不同时设置两者 | `internal/session/client.go:1751-1765` |
| P2-10 | 代理面的两处缺口：`AuthenticateRequest` 没有传输层元数据（headers、query、转发后的客户端地址），Cookie 或查询串鉴权无法接入；连接期间没有重新鉴权的路径，第二个 connect 是 3501 | `proxy.proto:52-58` |
| P2-11 | SDK 侧：TS SDK 没有 publish token 选项；两套 SDK 都不按位点去重（`sdks/go/client.go:862-878`）；Go SDK 不读 `connected.resumed`；TS SDK 不解析 `DISCONNECT_ERROR`（目前只走 WebSocket，不受影响） | `sdks/go`、`sdks/ts` |
| P2-12 | 其他文档同步 | 见下表 |
| P2-13 | 发布者无法排除自己：Ably 的 `echoMessages`、Pusher 的 `socket_id`、MQTT 的 No Local 都有；发布路径对所有订阅者扇出，只有 presence 与 survey 有排除。建议 `Publish.exclude_self` | `internal/session/hub.go:393` |
| P2-14 | 没有每条消息的 TTL，只有频道级 `history_ttl`。可评估 `Publish.ttl_ms` | `config-example.yaml:147` |
| P2-15 | 客户端一帧只能发一条信封，没有批量发布。可评估批量信封 | `pkg/transport/ws/handler.go:113-114` |
| P2-16 | 消息没有事件名；可以用 `content_type` 或 `Metadata` 变通。可评估 `Message.event` | `service.proto:153-160` |
| P2-17 | ROADMAP 与 v1.0 设计里的预留号已经不存在：`PresenceStatsQuery` 的入站 13 现在是 `presence_query`，`PresenceStats` 的出站 16 现在是 `presence_event`，`PresenceEvent` 的 4 现在是 `gen`。ROADMAP 仍写着 proto `reserved`。需要更新 ROADMAP，重新决定预留方式 | `docs/design/v1.0-platform-gaps.md:532-537`、`:561`、`:1399-1400`；`ROADMAP.md:202`；`service.proto:32`、`:52`、`:244` |

P2-12 的清单：

| 文档 | 位置 | 问题 |
| --- | --- | --- |
| `docs/developer/02-configuration.md` | `:512` | 写“按配置顺序求值，首个匹配的代理生效”；路由自 P1-15 起是最具体者胜（`internal/proxy/router.go:88-113`） |
| 同上 | `:559-562` | 四个 On* 钩子都写成“与连接同名的代理（即鉴权所用代理）”；只有 `OnConnected` 如此（P0-5） |
| `docs/developer/03-server-api.md` | `:400` | 称服务端订阅“与客户端主动订阅等价的完整订阅路径”（P1-17） |
| 同上 | `:509` | 称 `GetPresence` 的截断“经 `occupancy` 计数表达”；响应里没有 `occupancy`（P1-14） |
| `sdks/go/README.md:110`、`sdks/go/MIGRATION_GUIDE.md:94` | — | 断连码范围写成 3500 至 3513 |
| `protocol/proxyserver/handler.go:9-11`、`mux.go:25-27` | — | 称 RPCMux 与服务端路由器语义相同（首个匹配胜）；服务端已改为最具体者胜 |
| `internal/occupancy/defaults.go:3-5`、`README.md:263` | — | 仍提 `Connected.presence`、`connected.presence` |

## 7. `docs/protocol.md` 勘误

| ID | 位置 | 现文 | 实际 |
| --- | --- | --- | --- |
| DOC-1 | `:577` | 快照随 `connected.presence` 下发 | `Connected` 没有 presence 字段；快照是独立的 `presence` 信封（`internal/session/client.go:751-754`） |
| DOC-2 | `:582` | `server.presence.cluster_emit: true` 开启跨节点事件 | 该配置已移除，写入会被 `Validate` 拒绝（`config-example.yaml:82-85`） |
| DOC-3 | `:447` | 通过 `server.channels` 开启 survey | 配置现为 `server.authorizer`（`config-example.yaml:58-81`） |
| DOC-4 | `:316-320` 等全部示例 | `"offset": 42` | `"offset": "42"`。所有 64 位整数都是字符串（P1-22） |
| DOC-5 | `:338` | `"id": "msg-uuid"` | `<channel>-<offset>`；transient 为 UUID（`internal/session/hub.go:41-59`） |
| DOC-6 | `:253-256` | gap 且不足上限时 `truncated` 为 false | 空批次带 gap 时为 true（`internal/runtime/recover.go:322-327`） |
| DOC-7 | `:177-179` | 只有两种情况从头回放 | 还有第三种：非 resume 请求的 cursor epoch 与当前不符（`internal/runtime/recover.go:379-381`） |
| DOC-8 | `:136` | `client_id` 必填 | 服务端不校验，Go SDK 默认传空串 |
| DOC-9 | `:5` | 传输为 WebSocket、gRPC、QUIC | 还有 KCP（P1-23） |
| DOC-10 | `:522`、`:524` | `POLICY_DENIED` 为策略阻止；`RATE_LIMITED` 仅发布限速 | 见 P1-24 |
| DOC-11 | `:547` | 3503 的用例是 shutdown drain | 见 P0-1 |
| DOC-12 | `:279-281` | “忽略新字段的旧客户端仍可工作” | 项目不要求向后兼容 |
| DOC-13 | `:60` | ID 回显到“对应的响应” | 见 P0-4 |
| DOC-14 | `:265-267` | `SubscribeAck.recover` 只有三种取值 | 枚举还有 `RECOVER_STATE_FAILED`，线上不发（P1-3） |
| DOC-15 | `:73`、`:85` | `sub_refresh` 是“刷新订阅 token” | 请求里没有 token（P1-6） |
| DOC-16 | `:134-140`、`:296-326` | Connect 与 Publish 的字段说明 | 缺 `client_type`、`caps`；Publish 没有 `token`、`transient`、`idempotency_key`、`metadata` 的说明 |
| DOC-17 | `:156-182` | Session Resumption | 可用条件、`resumed: false` 的含义、session ID 的采纳都没有说明（P1-11） |
| DOC-18 | `:9-25` | WebSocket 协商 | 未提不提供子协议时的行为，未提 `permessage-deflate` |
| DOC-19 | 全文 | — | 内部代号（KD-K31、PR-07、PR-03、PR-KA-D6、B3）对外没有意义 |
| DOC-20 | 全文 | — | 缺 P1-19 至 P1-25 七项规范 |

## 8. 保持不动的部分

以下设计明确且有实现支撑，本次不需要改：

- `Position` 用 optional offset、禁止 0 表示未设置；`GapReason` 与 `truncated`、`gap` 正交。
- 命名空间在单一分发入口集中校验（`internal/session/namespace.go`）。
- 版本闸门 fail-closed，在暂存 session ID 和鉴权之前执行。
- 控制帧与数据帧双 lane，以及慢消费者的处理。
- 多数代理路径的固定模板错误、读循环的 panic 隔离、帧长上限、解压炸弹防护。
- gRPC 传输对标准客户端开放：服务端用强制 codec，按 grpc-go 的实现（`server.go:1768-1771`，强制 codec 时忽略对端的 content-subtype）推断，标准 `application/grpc+proto` 客户端可以直接连接。这一条没有实测。

## 9. 能力覆盖对照：与主流消息平台

### 9.1 口径

- 问题：`proto` 定义的消息格式本身能否表达主流消息平台的线上能力。只看格式能否表达，不看服务端是否实现；服务端缺口见 §3、§4。
- 基准取自 `ROADMAP.md:3`：主场景是 IM、Chat Room、Gaming、IoT，Centrifugo 只作参考。分三层：
  - A 层，实时推送平台：Pusher、Ably、PubNub、Centrifugo、Socket.IO。与 MessageLoop 定位相同，要求格式能覆盖。
  - B 层，消息中间件与事件流：MQTT 5、NATS JetStream、Kafka。IoT 场景会碰到它们的习惯用法，取其中已经进入实时平台的能力作参照。
  - C 层，IM 应用层能力：输入状态、已读、回执、reactions、编辑与撤回。多数能由现有原语组合出来，只判断格式是否阻碍。
- 其他平台的字段与参数按官方文档逐项核实，来源见 §9.6。核实纠正了三个常见印象：Ably 的 `clientId` 只是归属标注，不能用来定向发布；Ably 没有每条消息的 TTL；Centrifugo 的 `since` 是位点而不是时间，v4 之后也没有通配订阅。
- “发布后再补”一列区分两种情况：追加字段或信封就能解决，与必须改型。

### 9.2 A 层：实时推送平台

| # | 能力 | 代表平台的线上形式 | MessageLoop 消息格式 | 判定 | 发布后再补 |
| --- | --- | --- | --- | --- | --- |
| 1 | 连接身份 | Ably `clientId`；Centrifugo 连接级 `user` | `Connect` 的 `client_id`、`client_type`、`token`；user 由鉴权代理裁定 | 覆盖 | — |
| 2 | 断线恢复 | Ably `recover` 加恢复键；Centrifugo 连接级 `session` 加订阅级 `recover`、`epoch`、`offset`；Socket.IO 会话 ID 加每个包的 `offset` | `session_id` 加 `recover`、`cursor`、`fresh`，结果经 `recover_complete` 可见 | 覆盖；可用条件见 P1-11 | — |
| 3 | 通配订阅 | 四家实时平台都没有。NATS 的 `*`、`>`，MQTT 的 `+`、`#` 有 | `*` 与末尾 `**` | 优势 | — |
| 4 | 消息体 | Ably `name`、`data`、`extras.headers`；Centrifugo `data`、`tags`；Pusher 只有字符串 | `Payload` 的 text、binary、json 加 `content_type`，加 `Metadata` | 覆盖；变体保留是优势 | — |
| 5 | 服务端时间戳 | Ably `timestamp`；PubNub `timetoken`。Centrifugo 的 publication 没有 | `Message` 没有；信封 `time` 是发送时间 | 缺口 | 追加即可，历史可回填（P1-9） |
| 6 | 发布者身份 | Ably `clientId`；PubNub `publisher`；Centrifugo 的 `info.client`、`info.user` | 没有。`Metadata` 由发布者自填，可以伪造 | 缺口 | 字段可追加，历史无法回填（P1-26） |
| 7 | 幂等发布 | Ably `id`，2 分钟窗口。Centrifugo 没有 | `idempotency_key` 有字段，无实现 | 缺口 | 追加即可（P0-2） |
| 8 | 按位点回放 | Ably `rewind` 的消息序号形式；Centrifugo `offset` 加 `epoch` | `cursor` 加 `stream_epoch` | 覆盖 | — |
| 9 | 最近 N 条 | Ably `rewind` 的条数形式，上限 1000 | 没有。没有 cursor 也没有服务端记录时，恢复被跳过 | 缺口 | 追加字段（P1-27） |
| 10 | 按时间回放 | Ably `rewind` 的时间形式，如 `10s`、`5m` | 没有。历史只按位点读 | 缺口 | 追加字段（P1-27） |
| 11 | 不订阅读历史 | Ably `start`、`end`、`direction`、`limit`；PubNub `start`、`end`、`count` | 客户端没有。Server API 只有 `since` 加 `limit`，升序 | 缺口 | 追加信封（P1-27、P1-13） |
| 12 | Presence 快照与事件 | Pusher、Ably、PubNub、Centrifugo 都有；Socket.IO 没有 | 快照、`presence_event`、`presence_query`，带 `user_id`、`client_id`、`session_id` | 覆盖；超过 256 条只截断，无分页 | — |
| 13 | Presence 成员数据 | Ably `data`；PubNub `state`；Centrifugo `conn_info`、`chan_info`。Ably 另有 `update` 动作 | `PresenceInfo` 只有四个固定字段，动作只有 join 与 leave | 缺口 | 追加字段与动作（P1-28） |
| 14 | 占用统计 | Ably 占用指标带内下发 | 快照里有 `occupancy`，依赖 presence 开启。ROADMAP 所说的 PresenceStats 预留号已不存在 | 部分 | 见 P2-17 |
| 15 | 服务端定向投递 | 四家都没有。Ably 的 `clientId` 不做路由 | `Destination` 的 `channels`、`sessions`、`users` | 优势 | — |
| 16 | 服务端发起订阅 | Centrifugo 有服务端订阅 | Server API 有，客户端没有通知信封 | 部分 | 追加信封（P1-5） |
| 17 | 订阅令牌续期 | Centrifugo `sub_refresh`，由客户端提交新 token | `SubRefresh` 不带 token | 部分 | 需改型（P1-6） |
| 18 | 订阅附带数据 | Centrifugo 订阅请求的 `data` | 只有 `token` | 变通 | 追加字段 |
| 19 | 双向 RPC | Centrifugo `rpc`；Socket.IO acknowledgement | `rpc_request`、`rpc_reply` | 覆盖 | — |
| 20 | 服务端推送到连接 | Centrifugo `message`；Socket.IO 直接 emit 到 socket | Server API 定向到 session 的 `Message`，`channel` 为空 | 覆盖；形态见 P1-8 | — |
| 21 | 客户端发不需应答的消息 | Centrifugo `send`；Socket.IO 不带 ack 的 emit | 没有。可以用 RPC 或发布到私有频道 | 变通 | 追加信封 |
| 22 | 请求扇出 | 无对应 | `survey_request`、`survey_reply`、`survey_result` | 优势 | — |
| 23 | 缺口通知 | 无对应 | `gap_notice` | 优势 | — |
| 24 | 不收自己的消息 | Ably `echoMessages`；Pusher `socket_id`；Socket.IO `broadcast`；MQTT No Local | 没有。发布路径对所有订阅者扇出 | 缺口 | 追加字段（P2-13） |
| 25 | 批量发布 | Ably 一次发多条；Centrifugo 一帧带多条命令，JSON 以换行分隔 | 客户端一帧一条信封。Server API 的 `Publish` 是批量的 | 部分 | 追加信封或改帧（P2-15） |
| 26 | 每条消息的 TTL | PubNub `ttl`；MQTT Message Expiry Interval。Ably 没有 | 没有，只有频道级 `history_ttl` | 缺口 | 追加字段（P2-14） |
| 27 | 事件名 | Pusher `event`；Ably `name`；Socket.IO 事件名。Centrifugo 没有 | 没有专用字段。可以用 `content_type` 或 `Metadata` | 变通 | 追加字段（P2-16） |
| 28 | 移动推送附带 | Ably `extras.push` | 没有 | 缺口 | 取决于定位（D26） |
| 29 | 消息编辑、撤回、reactions | Ably 的 `message.update`、`message.delete` 等 `action`；PubNub Message Actions | 没有专用信封。可以发布新消息，用 `Metadata` 引用目标的 `Position` | 变通 | 见 D26 |

### 9.3 B 层：消息中间件与事件流

| 能力 | 代表 | MessageLoop 消息格式 | 判定 |
| --- | --- | --- | --- |
| 回放策略 | JetStream `deliver_policy`：`all`、`last`、`new`、`by_start_sequence`、`by_start_time`、`last_per_subject`；Kafka `seek`、`offsetsForTimes` | `fresh` 对应 `all`，`cursor` 对应按位点 | 部分（P1-27） |
| 保留消息与最后值 | MQTT 的 RETAIN 标志；JetStream KV bucket | 没有。“只要最近 1 条”就是 P1-27 的特例 | 未覆盖（D26） |
| 消费者组与工作队列 | JetStream 的 durable consumer、queue group、`workqueue` retention；Kafka consumer group；MQTT `$share/{ShareName}/{filter}` | 没有，全部扇出。survey 是请求扇出，不是消费组 | 定位外（D26） |
| 端到端确认 | MQTT QoS 1、2；JetStream `ack_policy` | 只有发布端的 `publish_ack`，表示 broker 已接受。订阅端没有确认 | 定位外（D26） |
| 多跳请求应答 | NATS 的 reply subject，多个应答者时取第一个；MQTT 的 Response Topic 加 Correlation Data | 同步 RPC 经代理；survey 收全部应答；客户端之间要靠 `Metadata` 约定 | 部分 |
| 消息属性 | MQTT 5 的 PUBLISH Properties：Content Type、User Property、Message Expiry Interval、Response Topic、Correlation Data、Payload Format Indicator、Topic Alias | `content_type` 与 `Metadata` 有；过期与回复主题没有；关联靠信封 ID | 大部分覆盖 |
| 遗嘱 | MQTT 的 Will | 没有。ROADMAP 列为 v1.x 预留 | 未覆盖，已规划 |
| 键与分区 | Kafka record 的 `key` 与分区 | 频道内单序，没有键 | 定位外 |

### 9.4 C 层：IM 应用层能力

| 场景 | 用现有原语怎么组合 | 格式是否阻碍 |
| --- | --- | --- |
| 输入状态 | `transient` 发布 | 不阻碍 |
| 已读与送达回执 | `transient` 发布或 RPC | 不阻碍 |
| 进入会话：订阅，拉最近 20 条，从该处续传 | 订阅加回放最近 N 条 | 阻碍：没有最近 N 条（P1-27） |
| 离线后合并 | 按位点恢复 | 阻碍：没有服务端时间戳，无法按时间取舍（P1-9） |
| 显示发送者 | — | 阻碍：没有可信的发布者身份（P1-26） |
| 在线状态与自定义状态 | presence | 阻碍：成员没有自定义数据（P1-28） |
| 引用、回复、reactions、撤回 | 发布新消息，`Metadata` 引用目标的 `Position` | 不阻碍。引用键必须用 `Position`，不能用 `Message.id`（P1-7） |
| 未读数、会话列表 | 服务端业务 | 不阻碍 |

### 9.5 小结

- 与定位相同的实时推送类，核心能力的格式已经覆盖：连接与恢复、频道与通配、三种消息体、按位点回放、presence、RPC、服务端定向。其中四项是四家平台都没有的：通配订阅、session 与 user 定向、survey、`gap_notice`。
- §9.2 的 29 项分布：覆盖 7，优势 4，部分 4，变通 4，缺口 10。
- 格式层面的缺口集中在四处：消息没有服务端盖章的身份和时间；历史只有“全部”和“按位点”；presence 成员没有自定义数据；没有幂等发布，也没有“不收自己的消息”。
- 十个缺口里只有发布者身份必须在发布前定。其余都能靠追加字段或信封补上；发布者身份不能，字段存在之前写入的历史永远没有发布者。时间戳可以回填，因为发布时间已经存储（`internal/stream/broker.go:52`）。
- 属于定位边界、需要在文档里写明的：消费者组、端到端确认、保留消息、移动推送（D26）。

### 9.6 来源

- Ably：[消息](https://ably.com/docs/realtime/messages)、[rewind](https://ably.com/docs/channels/options/rewind)、[history](https://ably.com/docs/realtime/history)、[幂等](https://ably.com/docs/platform/architecture/idempotency)、[presence](https://ably.com/docs/realtime/presence)、[occupancy](https://ably.com/docs/presence-occupancy/occupancy)、[echo](https://ably.com/docs/channels/options/echo)、[消息更新与删除](https://ably.com/docs/messages/updates-deletes)、[push](https://ably.com/docs/push/publish)、[连接状态](https://ably.com/docs/connect/states)
- Pusher：[WebSocket 协议](https://pusher.com/docs/channels/library_auth_reference/pusher-websockets-protocol)、[REST API](https://pusher.com/docs/channels/library_auth_reference/rest-api/)、[presence](https://pusher.com/docs/channels/using_channels/presence-channels)
- PubNub：[subscribe](https://www.pubnub.com/docs/sdks/javascript/api-reference/subscribe)、[publish 与 signal](https://www.pubnub.com/docs/sdks/python/api-reference/publish-and-subscribe)、[storage and playback](https://www.pubnub.com/docs/sdks/javascript/api-reference/storage-and-playback)、[presence](https://www.pubnub.com/docs/sdks/python/api-reference/presence)、[message actions](https://www.pubnub.com/docs/pub-sub/message-actions/overview)
- Centrifugo：[client protocol](https://centrifugal.dev/docs/5/transports/client_protocol)、[client API](https://centrifugal.dev/docs/5/transports/client_api)、[channels](https://centrifugal.dev/docs/server/channels)、[presence](https://centrifugal.dev/docs/server/presence)、[proxy](https://centrifugal.dev/docs/server/proxy)、[channel patterns](https://centrifugal.dev/docs/pro/channel_patterns)、[WebSocket 配置](https://centrifugal.dev/docs/5/transports/websocket)、[client.proto](https://github.com/centrifugal/protocol/blob/master/client.proto)
- Socket.IO：[事件与 ack](https://socket.io/docs/v4/emitting-events/)、[广播](https://socket.io/docs/v4/broadcasting-events/)、[连接状态恢复](https://socket.io/docs/v4/connection-state-recovery)、[rooms](https://socket.io/docs/v4/rooms/)
- NATS：[request-reply](https://docs.nats.io/concepts/request-reply)、[subjects](https://docs.nats.io/concepts/subjects)、[JetStream headers](https://docs.nats.io/reference/jetstream/api/headers)、[policies](https://docs.nats.io/learn/jetstream/policies)、[delivery 与 ack](https://docs.nats.io/learn/jetstream/delivery-and-acknowledgment)、[queue groups](https://docs.nats.io/concepts/queue-groups)、[KV](https://docs.nats.io/nats-concepts/jetstream/key-value-store)、[duplicate window](https://docs.nats.io/reference/config/jetstream/limits/duplicate_window)
- MQTT 5：[OASIS 规范](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)，PUBLISH Properties 见 §3.3.2.3，订阅选项见 §3.8.3.1，共享订阅见 §4.8.2，Will 见 §3.1.2.5
- Kafka：[消息格式](https://kafka.apache.org/44/implementation/message-format/)、[consumer](https://kafka.apache.org/44/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html)、[producer](https://kafka.apache.org/44/javadoc/org/apache/kafka/clients/producer/KafkaProducer.html)

## 10. 评审重点：需要裁决的决策

| ID | 决策点 | 选项 | 建议 |
| --- | --- | --- | --- |
| D1 | 停机断连码（P0-1） | 排空方案已随集群设计裁决（Redirect 加 3516，S1M-15 实施）。待确认的只有发布的前置关系：A 协议在 S1M-15 落地之后才对外发布；B 协议先发布，排空暂用 3000 | A |
| D2 | `idempotency_key`（P0-2） | A 删除；B 实现，按 `(channel, key)` 在一个窗口内去重，Ably 与 JetStream 的窗口都是 2 分钟；C 保留字段，在 proto 注释和协议文档里写明当前忽略 | B。IM 主场景需要断线重发不重复，Ably 与 JetStream 都有先例。发布前来不及实现就选 C，现状是连“忽略”都没有说明 |
| D3 | `caps`（P0-3） | A 删除两个 caps 字段；B 定义闭集并校验 | A，与集群设计一致 |
| D4 | 异步 survey 失败的关联（P0-4） | A worker 的错误帧回显请求的信封 ID；B 在 `Error.metadata` 里带 `request_id`；C 失败也走 `survey_result.error` | A。规则最简单：任何请求的失败都是带请求 ID 的顶层 `error` |
| D5 | 信封 ID 的规范（P0-4） | — | 写入文档：响应请求的帧都带请求 ID，一个请求可对应多帧；服务器主动帧带服务端生成的 UUID，仅用于日志关联；去重用位点 |
| D6 | 钩子字段（P0-5） | A 保留 `username`，统一填 user ID；B 改为显式字段，`OnDisconnected` 增加断连码与原因；C 在 B 之上给钩子分配独立的方法名 | B 加 C |
| D7 | HTTP 代理的方法判别（P0-6） | A 路径后缀，如 `POST <endpoint>/subscribe_acl`；B 请求头 `X-MessageLoop-Method`；C 请求体包装成带 method 字段的对象 | A |
| D8 | 内部错误文本（P0-7） | — | 统一固定文案，原文只进日志；`Error.message` 在文档里声明不属于契约；Server API 增加 status 映射 |
| D9 | `PublishResponse`（P0-8） | A 逐条、逐目标的结果，含 position 与 error；B 只返回失败的 id 列表 | A，形状见 §5 |
| D10 | 频道语法（P1-1） | A 每段 1 至 64 字符，字符集 `[A-Za-z0-9_-]`，整串不超过 255 字节，`*` 与 `**` 只能是完整的一段；B 只加长度上限，不限字符集 | A。依赖：先删 legacy presence channel（它用 `/`）；上线前审计现有频道名和服务端内部使用的频道名 |
| D11 | `PresenceEvent.action`（P1-2） | A enum；B 保持 string 并声明取值闭集 | A |
| D12 | 服务端发起的订阅变更（P1-5） | A 新增 `subscribed` 与 `unsubscribed` 信封，带 `reason`；B 保持静默，写入文档 | A |
| D13 | `SubRefresh`（P1-6） | A 请求改为携带 channel 加 token 的订阅列表，ack 返回被吊销的频道，后端故障不吊销；B 删除 `SubRefresh`，吊销交给 Server API；C 保持现状，写入文档 | A。SDK 已暴露该接口，“刷新 token”却带不了 token，名不副实 |
| D14 | `PublishAck.id` 与 `Message.id`（P1-7） | A 更正注释并写入文档；B `PublishAck` 改为返回消息 ID | A。发布者可以由 position 推出消息 ID |
| D15 | `Message.publish_time`（P1-9） | A 增加；B 不加，由应用放进 `metadata` | A |
| D16 | 错误信封的主体（P1-10） | A 约定 `Error.metadata` 的键（`channel`、`request_id`、`disconnect_code`）并登记成表；B 给 `Error` 增加可选的 `subject` 字段 | A，不改线格式 |
| D17 | 自选 session ID（P1-11） | A 服务端始终生成 session ID，客户端传入的只用于匹配 resume；B 保持采纳，写入文档 | A |
| D18 | resume 语义（P1-11） | A 文档写明现状；B 增加“断线后会话保留窗口”，属独立设计 | 现在选 A；B 与集群设计的 resume 检查点一并另议 |
| D19 | 未知与空信封（P1-12） | A 保持 3501，写入演进规则；B 改为 `BAD_REQUEST` 软错误，不断连；connect 前的帧同样改 3501 并带错误帧 | B |
| D20 | Server API 读接口的结果完整性（P1-13 至 P1-15） | — | `GetHistory` 加 `next_since`、`has_more`、`gap`；“最近 N 条”与读取方向见 D24。`GetPresence` 加 `occupancy`、`truncated`；`Survey` 加询问数 |
| D21 | 死字段清理（P1-3） | A 全部删除并 `reserved`；B 保留其中一部分（请指定） | A |
| D22 | 协议代际 | A 保持 2；B 升 3 | A。2.0.0 就是首个对外代际，与集群设计一致 |
| D23 | 发布者身份（P1-26） | A `Message` 增加服务端填写的 `client_info`，含 `user_id`、`client_id`、`session_id`，Server API 发布的消息不带；B 不加，文档建议应用自己放进 `metadata`；C 加，但按频道策略决定是否附带 | A。Ably、PubNub、Centrifugo 都带；`metadata` 可以伪造；字段存在之前写入的历史无法回填 |
| D24 | 历史读取方式（P1-27） | A `Subscription` 增加 `rewind`（最近 N 条）与 `since_time`（某时刻之后），回放结束后进入实时；B 新增不订阅的历史查询信封；C A 加 B | A 先做，B 视需要再议。Server API 的 `GetHistory` 同步补“最近 N 条”与读取方向 |
| D25 | presence 成员数据（P1-28） | A `PresenceInfo` 增加 `data`，动作增加 `UPDATE`，新增入站 `presence_update`；B 保持现状，自定义状态用 `transient` 发布 | A。IM 是主场景；Ably、PubNub、Centrifugo 都有 |
| D26 | 定位边界 | 消费者组与工作队列、端到端确认、保留消息、移动推送、消息编辑与撤回、遗嘱，逐项决定写进 ROADMAP 的非目标还是排期 | 前四项写进非目标；编辑与撤回写成“发布新消息并用 `Position` 引用”的约定；遗嘱保留在 v1.x |

## 11. 建议的实施顺序

以下是顺序建议，未获批准前不实施。

1. 裁决 §10。
2. 一个协议修订 PR：五个 proto、`docs/protocol.md`、`error_codes_test.go`，字段号按 §5，与集群设计 §3.7 协调。
3. 服务端行为：P0-4、P0-5、P0-6、P0-7、P0-8，以及 P1-4 至 P1-18；能力对照新增的 P1-26 至 P1-28 视裁决结果排入。
4. 两套 SDK 同步（P2-11）。
5. 文档对齐（§7、P2-12）；ROADMAP 的非目标声明（D26）与预留号说明（P2-17）；`buf breaking` 建基线。
6. 发布前复核：`buf lint`、`buf breaking --against <基线>`、带 Redis 的 `go test ./...`、两套 SDK 的测试。
