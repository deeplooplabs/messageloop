# MessageLoop 协议发布前审查

| 字段 | 值 |
| --- | --- |
| 状态 | Accepted（2026-12-27 评审通过，实施中）。拆分与进度见 [§11](#11-实施计划)；逐 PR 规格在 `docs/design/tasks/prr-*` |
| 日期 | 2026-12-26；2026-12-27 按新基线逐条复核，并经七路独立复核（§2.2） |
| 基线 | `main` @ `9cfd7ce`。文中行号以该提交为准 |
| 范围 | `proto/messageloop/{client,shared,proxy,server}/v2` 下 5 个 `.proto` 与 `docs/protocol.md`，逐条对照服务端实现和两套官方 SDK；§9 另与主流消息平台做能力覆盖对照 |
| 兼容性 | 不要求向后兼容，这是项目在内测阶段的整体立场（2026-12-27 维护者重申）。本文不为旧客户端、旧 SDK 或混合版本做任何设计；建议本文列出的破坏性修改攒成一次服务端与两套 SDK 的协同发布，一次改到位 |
| 关联 | [百万并发连接集群设计](2026-12-26-million-connection-cluster.md)（下称“集群设计”；2026-12-26 评审通过，S1M-01 至 S1M-22 已合入）：其 §3.7 占用的字段号已进入基线，见 §5 · [Delivery Offset Semantics](delivery-offset-semantics.md) · [Session Ownership Reliability](session-ownership-reliability.md) |
| 评审入口 | 实施看 [§11](#11-实施计划)；复核后各条目的状态见 [§2.1](#21-复核记录)，独立复核改了什么见 [§2.2](#22-独立复核)；需要裁决的决策集中在 [§10](#10-评审重点需要裁决的决策)；与主流平台的能力覆盖对照在 [§9](#9-能力覆盖对照与主流消息平台) |

## 1. 结论

**不建议按现状对外发布。**

协议骨架是完整的：信封、会话恢复与位点、命名空间、错误分级都有明确设计，并且大体已经落地（§8）。问题集中在四类：

1. **线上的字段与实际行为不符。** 名为幂等键的字段不幂等，名为协商的字段只是回显，注释承诺回带的字段没有回带，注释说是消息 ID 的字段其实是请求 ID。
2. **调用方无从得知的结果。** Server API 的 `Publish` 部分失败不可见；服务端发起的订阅变更和吊销对客户端不可见；异步 survey 失败无法关联到请求。
3. **规范缺章。** 顺序与投递保证、限制值、断连信封、JSON 编码规则都没有写；`docs/protocol.md` 另有 23 处与实现不符。
4. **能力覆盖有缺口。** 与主流实时推送平台对照（§9），核心能力的格式已经覆盖；缺口集中在四处：消息没有服务端盖章的发布者身份和时间，历史只能按位点回放，presence 成员没有自定义数据，没有幂等发布。其中只有发布者身份必须在发布前定。

2026-12-27 按新基线复核：集群设计实施后，停机排空不再下发终态码，P0-1 已解决；`docs/protocol.md` 的两处勘误已改。其余结论全部成立。新合入的代码改写了三项的现状：会话租约不再有 TTL（P1-11），扇出改为非阻塞、位点由 writer 回填（P1-19），攒批默认开启并新增了准入、排空与恢复限流（P1-20）。新协议面（`Redirect`、`PresenceBatch`、`cell_id`、3515、3516）没有带来新的发布阻断项，带来两处新的文档漂移（DOC-21、DOC-22）。

随后做了七路独立复核（§2.2）。没有结论被推翻。更正了 13 处（§2.2 有逐条对照），其中 6 处是事实错误，最要紧的是 `resumed: true` 漏了第三种来源（P1-11）；另补入初稿没有覆盖的 3 项事实和 2 处新的文档矛盾（DOC-22、DOC-23）。

分级：

| 级别 | 数量 | 含义 |
| --- | --- | --- |
| P0 | 9 | 发布后成为不可逆契约，或属安全问题。P0-1 已解决，其余 8 项发布前必须处理（§3） |
| P1 | 28 | 线上字段的新增、删除、改型，或规范缺口。发布后再修就是破坏性变更（§4） |
| P2 | 17 | 清理项与 SDK 侧缺口，不阻断发布（§6） |
| DOC | 23 | `docs/protocol.md` 勘误（§7），其中 2 处已改；另 7 处其他文档同步项见 P2-12 |

## 2. 审查方法

- 逐行阅读 5 个 `.proto` 和 `docs/protocol.md`，再读服务端的对应实现：`internal/session`（client、session、hub、heartbeat、namespace、takeover）、`internal/runtime`（recover、node、broadcast_batcher、cluster_resume、cluster_commands）、`internal/serverapi`、`internal/proxy`、`internal/wire`、`pkg/transport/{ws,grpc,quic,kcp,framing}`、`pkg/topics`。
- Server API、Proxy、两套 SDK 三路各做了一项并行调研，结论写入前都对着源码复核过。2026-12-27 的复核同样分这三路重查，会话与运行时核心则逐条重读；被判为“已解决”或“有变化”的条目另做了抽查。文中引用的位置全部按基线 `9cfd7ce` 重新核对。
- JSON 线格式是实测的：在仓库外用 `protocol` 模块跑了一个临时程序，验证 protojson 的输出与接受范围（结果见 P1-22）。临时程序已删除。`protocol/marshaler.go` 此后没有改动，结论仍然有效。
- `buf lint`（STANDARD）在基线上通过。
- 能力对照（§9）引用的其他平台字段与参数，按官方文档逐项核实：Ably、Pusher、PubNub、Centrifugo、Socket.IO、NATS JetStream、MQTT 5（OASIS 规范）、Kafka，来源见 §9.6。
- **没有做的**：端到端运行。P1-11（resume 的可用条件）是从代码路径推出的，没有起服务验证。P0-1 的解决依据是服务端下发点、两套 SDK 的判定点，以及 S1M-21 压测提交（`aaebc43`）记录的滚动发布结果：3516 共 998 次，3503 零次。

### 2.1 复核记录

初稿基于 `9d7b7fe`。此后合入 60 个提交：集群设计的 S1M-01 至 S1M-22、框架迁移的 MIG-M1 至 MIG-M4，以及本文初稿。与协议相关的变化和它们影响的条目：

| 合入的变化 | 对协议的影响 | 涉及条目 |
| --- | --- | --- |
| S1M-05、S1M-15：排空协议 | `OutboundMessage.redirect = 20`，断连码 3515、3516。停机改为先发 `Redirect{DRAIN}` 再以 3516 关闭，3503 在服务端不再有触发点 | P0-1 已解决；P2-7；DOC-11 已解决 |
| S1M-19：Cell 路由 | `Connect.cell_id = 8`、`Connected.cell_id = 6`。`WRONG_CELL` 也以 3516 关闭 | P2-7；§5 的字段号起点 |
| S1M-22：presence 攒批 | `OutboundMessage.presence_batch = 21`，默认关闭。同一个 join 或 leave 事件有了两种线上形态 | P1-25；§9.2 第 12 行 |
| S1M-14：准入控制与恢复限流 | 超限的连接收到 `Redirect{SERVER_BUSY}`，再以 3515 关闭 | P1-20 |
| S1M-10、S1M-11、S1M-13：会话状态与恢复检查点 | 会话租约不再有 TTL；节点租约 20 s；`resume_window` 10 分钟；恢复起点改为快照偏移、已落盘偏移、客户端 cursor 三者的最大值 | P1-11、P1-27；DOC-7；新增 DOC-21 |
| S1M-17、S1M-18：非阻塞扇出，攒批默认开启 | `publish_ack` 不再隐含“已写出”；队列满即 3512 | P1-19、P1-20、P2-8 |
| S1M-20：文档收口 | `docs/protocol.md` 补了 `redirect`、`presence_batch`、`cell_id`、3515 与 3516 | DOC-2、DOC-11 已解决；DOC-16、DOC-17 部分变化 |
| MIG-M1 至 MIG-M4：框架迁移 | 没有协议面变化。启动流程重写后排空四步的次序不变（`cmd/server/main.go:266`、`:281`、`:223`） | 无；P0-1 仍已解决 |

逐条状态：

| 状态 | 条目 |
| --- | --- |
| 已解决 | P0-1；DOC-2、DOC-11 |
| 结论不变，现状描述已改写 | P1-19、P1-20、P1-21 |
| 结论不变，现状描述已改写，独立复核后又更正 | P1-11 |
| 结论不变，补充了新证据或修正了细节 | P0-1、P0-4、P0-5、P1-1、P1-3、P1-7、P1-14、P1-15、P1-24、P1-25；P2-4、P2-7、P2-11、P2-13；DOC-1、DOC-7、DOC-16、DOC-17、DOC-19、DOC-20 |
| 原文有误，已更正 | P2-10：`AuthenticateRequest` 一直带 `remote_addr`，缺的只是 HTTP headers 与 query。P1-23：KCP 没有首流超时 |
| 新增 | DOC-21、DOC-22、DOC-23；P0-7 补一处初稿漏列的路径 |
| 已有裁决 | D1、D3、D22（集群设计 §10）；D18 的现状已变，见该行。2026-12-27 维护者重申不要求向后兼容，P1-25 据此改写 |
| 仍成立 | 其余 P0、P1、P2、DOC 条目，以及 D2、D4 至 D17、D19 至 D21、D23 至 D26 |

### 2.2 独立复核

上一轮复核之后，另派七个互不通气的审计任务，各自从源码重新推导事实再与本文比对，并被要求主动找反例。分工是：P0 与合入变化；会话与运行时；Server API 与清理项；两套 SDK；文档勘误；线格式与 JSON 实测（在仓库外重建测试）；全文行号审计（分两段）。每份报告里的“被推翻”“不精确”“行号错误”都由本人回到源码逐条核实后才改入本文。

结果：

- 没有一条结论被推翻。P0-1 的“已解决”被专门攻击过排空时队列已满、writer 已停、集群驱逐、Server API 显式断开等路径，没有找到残留的 3503 或其他终态码。
- 审计覆盖的 275 处 `文件:行号` 引用里 271 处准确。4 处有问题（2 处事实错了、2 处引文范围不全），已全部改正。
- JSON 线格式规则在仓库外全部重跑，逐条复现。

核实后改入本文的更正（13 处）：

| 条目 | 原文的错 | 更正 |
| --- | --- | --- |
| P1-11 | 把 `resumed: true` 归为两种来源，漏了“跨节点接管仍挂在活节点上的会话”；并把节点租约到期写成了接管的前置条件 | 三种来源；租约到期只用来裁决失败的接管（见该条） |
| P1-23 | 把 QUIC 的“首流 10 秒内打开”安到了 KCP 头上 | KCP 没有多路流，只有 TLS 握手超时 |
| P2-13 | 写“只有 presence 与 survey 有排除” | survey 的排除是节点级的，发起会话自己照样收到请求 |
| P1-1 | 写内嵌 `*`“语义未定义”，且没有提到已定义的部分 | `**` 只能在末段、命名空间语法已定义；内嵌 `*` 被判为通配却只匹配字面量自身 |
| P1-24 | `RATE_LIMITED` 只说 survey 也用 | 三处：发布限速、survey 在飞、survey 限速 |
| P0-1、§8 | “每个会话”都收到 `Redirect` | 排空瞬间队列已满的会话先被 3512 关闭，收不到 `Redirect` |
| P0-4 | 只写了异步失败帧带随机 ID | `survey_result` 成功帧也是随机 ID，是响应类帧里唯一的例外 |
| P0-5 | “四个钩子都只有三个字段”；未提未认证连接 | 三个字段是并集；未通过认证的连接也会触发 `OnDisconnected` |
| P2-4 | “其余四个文件是英文” | 只有 `errors.proto` 纯英文 |
| §8 | “读循环的 panic 隔离” | WebSocket 读循环没有 `recover()`，靠 `net/http` 兜底 |
| P1-25 | “旧 SDK 静默忽略未知信封” | 只对 Go SDK 成立；旧 TS SDK 会向 `onError` 报 `Unknown message type`。随后维护者重申不要求向后兼容，这一段分析的是旧 SDK 的行为，已整段删除；P1-25 改为只要求写明“不做兼容”的规则 |
| P1-3 | `RpcReply.request_id` 被当作“从不设置” | 服务端填了，恒等于信封 ID；死在消费侧 |
| P1-22 | 2^53 的例子写成 `9.007199254740992e+15` | 线上是 `9007199254740992`；精度丢失本身成立 |
| DOC-1、DOC-7、DOC-19、DOC-20 | 说得不准或不够全 | 见 §7 对应行 |

独立复核补入的遗漏：Go SDK 默认不自动重连（P0-1、P2-11）；手动重连不消费挂起的 `Redirect`（P2-11）；Server API 设置的 `Publication.id` 不会下发给订阅者（P1-7）；P1-20 漏了三个默认不限的限制项；`docs/protocol.md` 另有两处矛盾（DOC-22、DOC-23）。

没有复核的：§9 里关于其他平台的事实。它们不是本轮复核得出的结论，仍是初稿时按官方文档核实的那一版。按复核结果新写入本文的引用不在那次行号审计的范围内，每处都对照 `9cfd7ce` 的源码看过；本轮新增的实测只有枚举值的 JSON 输出一条，同样在仓库外跑的。

## 3. 发布阻断项（P0）

### P0-1　停机下发 3503，SDK 永不重连（已解决）

- 初稿的问题：`Node.Shutdown` 对全部连接下发 3503，两套 SDK 都把它判为终态，例行重启后一整个节点的客户端不再重连。
- 现状：S1M-15 已落地。排空先对每个会话发 `Redirect{DRAIN, retry_after_ms}`，`retry_after_ms` 在 `[0, drain_window)` 内均匀抽取（默认 10 s），再以 3516 `ServerDraining` 关闭（`internal/runtime/node.go:550-595`）；`Shutdown` 的兜底 `DrainAll` 同样是 3516（`:458-465`）。非测试代码里 3503 只剩定义与别名，没有触发点。启动流程的次序是先停止接入，再对会话排空，最后执行 `Shutdown`（`cmd/server/main.go:266`、`:281`、`:223`）。
- 例外：`Redirect` 走阻塞发送，排空瞬间出站队列已满的会话来不及收到它，会先被 3512 关闭（`internal/session/session.go:956-960`）；writer 已停的会话发送直接失败。两种情况拿到的都不是终态码，客户端仍会重连，只是没有错峰指引。
- SDK：两套 SDK 都把 3503 与 3514 判为终态，3515、3516 不在其中（`sdks/go/disconnect.go:51-61`、`sdks/ts/src/client/disconnect.ts:42-47`），并在下一次自动重连时消费 `Redirect`：等待时间取退避抖动与 `retry_after_ms` 的较大者，`endpoint` 非空且允许跟随时改拨该地址（`sdks/go/client.go:2587-2606`、`sdks/ts/src/client/client.ts:1097-1111`）。
- SDK 侧的前提：错峰指引只对开启自动重连的客户端生效。TS SDK 默认开启，Go SDK 默认关闭（`sdks/go/options.go:115`、`sdks/ts/src/client/options.ts:71`）；默认配置的 Go 客户端在任何断开之后都不会自己重连，排空也不例外。见 P2-11。
- `docs/protocol.md:587` 的 3503 说明已同步改写（DOC-11）。
- 留给协议修订的只有一点：3503 保留为 Server API `Disconnect` 显式指定的“禁止重连”语义，码表注释应照此改写（并入 P2-7）。

### P0-2　`Publish.idempotency_key` 没有实现

- 现状：生产代码没有任何引用。`internal/session/phase_a_audit_test.go:11-43` 的测试名就是 `TestAudit_IdempotencyKeyIgnored_PublishTwice`，断言“忽略 key 并发布两次”。两套 SDK 也都不设置它。
- 背景：这是有意预留。`docs/design/v1.0-platform-gaps.md:1399` 与 `ROADMAP.md:205` 都写明“v1.x 预留，服务端忽略”。问题在于协议文件和协议文档里没有任何地方说明它当前无效。
- 影响：对外发布后，使用者会按字段名假设“同 key 至多发布一次”，得到的是重复消息。
- 建议见 D2。

### P0-3　`caps` 协商是假的

- 现状：`Connected.accepted_caps` 直接等于 `connect.caps`（`internal/session/client.go:973`），不校验，也没有能力闭集。两套 SDK 从不读写这两个字段。
- 影响：客户端声明任何能力都会被“接受”。
- 与集群设计的关系：集群设计已裁决“不引入 caps 协商”，需要带内指引的路径统一走 `Redirect`。本文建议据此删除 `Connect.caps` 与 `Connected.accepted_caps`（D3）。裁决尚未实施。

### P0-4　请求关联 ID 的契约有破损

三件事叠在一起：

1. **异步 survey 的帧无法按信封 ID 关联。** 同步拒绝的错误帧回显请求 ID；worker 里的帧都用 `MakeOutboundMessage(nil)` 构造，信封 ID 是新 UUID——无论是异步失败（集群范围超限、内部错误，`internal/session/client.go:1976-1984`，调用点 `:1999`、`:2003`、`:2010`）还是成功的 `survey_result`（`:2017-2019`）。成功帧是响应类帧里唯一的例外：它只能靠 `SurveyResult.request_id` 关联。Go SDK 的 `deliverSurveyError` 先按非空 ID 查 pending 表，查不到直接返回，“只有一个 survey 在飞时兜底”的分支只在信封 ID 为空时才走得到（`sdks/go/client.go:2408-2440`）。该 survey 只能等本地超时。TS SDK 同样先按信封 ID 匹配（`sdks/ts/src/client/client.ts:765-780`）。
2. **一次请求对应多帧同 ID。** 一次 connect 会产生被拒频道的 `error`、`connected`、恢复失败的 `error`、若干 `presence`、回放 `publication`、每个频道一个 `recover_complete`，全部带同一个 ID。文档只写了一句“ID 会回显到对应的响应里”（`docs/protocol.md:60`）。
3. **服务器主动帧的 ID 是随机 UUID。** `publication`、`gap_notice`、`presence_event`、服务端 `ping`、下发的 `survey_request` 都如此（`internal/session/client.go:1268-1283`、`internal/runtime/node.go:2211`、`:2297`）。它不是消息 ID，不能用于去重。回放帧是例外，带的是触发它的请求 ID（`internal/runtime/recover.go:295`）。

建议见 D4、D5。

### P0-5　代理钩子的身份字段语义不一致，且缺租户信息

四个钩子的请求合起来只有 `session_id`、`channel`、`username` 三个字段（`proto/messageloop/proxy/v2/proxy.proto:105-132`）：`OnConnected` 与 `OnDisconnected` 只有 `session_id` 和 `username`，另外两个才带 `channel`。而 `username` 填的值不同：

| 钩子 | `username` 的实际内容 | 位置 |
| --- | --- | --- |
| `OnConnected` | `connect.client_id` | `internal/session/client.go:848-854` |
| `OnSubscribed` | user ID | `internal/session/client.go:1691-1697` |
| `OnUnsubscribed` | user ID | `internal/session/client.go:1778-1785` |
| `OnDisconnected` | user ID | `internal/session/session.go:727-737` |

另有三点：

- 任何钩子都不带 namespace、client_id、client_type；`OnDisconnected` 不带断连码和原因。多租户后端无法区分租户。
- 钩子没有专门的方法名。`OnSubscribed` 走 `subscribe` 路由，`OnUnsubscribed` 走 `unsubscribe` 路由，`OnDisconnected` 走 channel 为空的 `disconnect` 路由（`internal/session/client.go:1691`、`:1778`、`internal/session/session.go:727`）。一个 `channel: "*", method: "*"` 的宽路由会同时收到钩子和 RPC。只有 `OnConnected` 发给鉴权代理，并且只在客户端带了 token 时触发。
- connect 时的初始订阅和跨节点恢复不触发 `OnSubscribed`；`SubRefresh` 吊销不触发 `OnUnsubscribed`。
- 触发条件不对称：`OnConnected` 只在客户端带了 token 时发出，而 `OnDisconnected` 在会话关闭时无条件发出（`internal/session/session.go:727-736`），包括鉴权失败、版本不符这些从未连上的连接。后端会收到一个从未“连接过”的会话的断连事件。它还是同步调用的，带 5 s 超时，并且排在关闭传输之前（`:737-739`）：代理后端慢时，客户端看到断开会被推迟。

建议见 D6。

### P0-6　HTTP 代理请求没有方法判别信息

- 现状：九个方法都把请求的 protojson POST 到配置里的同一个 endpoint（如 `internal/proxy/http.go:162`、`:199`、`:235`、`:267`），方法名只进调试日志，不进路径也不进请求头（`:449-461`）。`SubscribeAcl` 与 `PublishAcl` 的请求体字段完全相同（channel、token、user_id、session_id），`OnConnected` 与 `OnDisconnected` 亦然（session_id、username）。
- 影响：单 endpoint 的 HTTP 后端无法区分收到的是哪种调用。
- 建议见 D7。

### P0-7　内部错误文本直接发给客户端

客户端协议侧，带原始 `err.Error()` 上线的路径：

| 路径 | 码 | 位置 |
| --- | --- | --- |
| 任何非断连错误的兜底 | `INTERNAL_ERROR` | `internal/session/client.go:309-318` |
| 鉴权代理调用失败 | `AUTH_ERROR` | `internal/session/client.go:567-577` |
| survey 计数或执行失败 | `INTERNAL_ERROR` | `internal/session/client.go:1999`、`:2010` |
| 历史读取失败 | `RECOVER_FAILED` | `internal/runtime/recover.go:611-615` |
| 跨节点恢复时订阅还原失败（复核时补列） | `RECOVER_FAILED` | `internal/session/client.go:1001-1009` |

- 鉴权那条最重：`HTTPStatusError.Error()` 会把后端响应体原样拼进去（`internal/proxy/http.go:63-68`），响应体读取上限 4 MiB（`:24`、`:472`），而且发给了尚未通过认证的连接。
- Server API 侧没有状态码映射：broker、presence、survey 的 Go 错误原样 `return`，gRPC 映射为 `Unknown` 并带原文（`internal/serverapi/api_handler.go:159-161`、`:174-180`、`:401-403`、`:475-478`）。已有的映射只覆盖参数校验与 ACL 拒绝。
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
| P1-1 | 频道语法只定义了一半：命名空间与 `**` 的位置规则已定义，topic 段却没有字符集和长度限制（实测 1 万字符、含空格与 `<` 的 topic 都能通过校验）；内嵌的单个 `*`（如 `a*b`）被 `IsWildcard` 判为通配、送进通配匹配器，却只匹配字面量自身 | `pkg/topics/matcher.go:39-41`、`:102-132`、`:185`；`pkg/topics/namespace.go:17-52` | 发布后无法再收紧，现在定稿（D10） |
| P1-2 | `PresenceEvent.action` 是 string | `service.proto:265` | 改 enum（D11） |
| P1-3 | 死字段与死信封 | 见下表 | 删除并 `reserved`（D21） |
| P1-4 | `Connected.subscriptions` 只回 channel，`ephemeral` 恒为 false，与 proto 注释“必须带回 ephemeral”相悖 | `service.proto:78`、`internal/session/client.go:2108-2119` | 回填。Go SDK 用服务端回写覆盖本地状态，注释还声称服务端列表对 ephemeral 是权威的（`sdks/go/client.go:909-935`），resume 后 ephemeral 订阅会变成非 ephemeral |
| P1-5 | 服务端发起的订阅与退订对客户端不可见 | `internal/runtime/cluster_commands.go:309-350` | 新增 outbound 通知信封（D12） |
| P1-6 | `SubRefresh` 不带 token；代理拒绝和后端故障都直接吊销订阅；客户端收不到通知，ack 为空 | `internal/session/client.go:1831-1895` | 重定语义（D13） |
| P1-7 | `PublishAck.id` 的注释写“消息 ID”，实际是请求 ID 回显；`Message.id` 的规则无处可查。Server API 设置的 `Publication.id` 是另一套：它被持久化并由 `GetHistory` 原样返回，却从不下发给订阅者，实时与回放的 `Message.id` 一律是 `<channel>-<offset>` | `service.proto:172`、`internal/session/client.go:1593`、`:1612`、`internal/session/hub.go:28-47`、`:451`；`internal/serverapi/api_handler.go:491`、`internal/runtime/recover.go:683` | 更正注释并写入文档（D14） |
| P1-8 | 定向会话投递的 `Message`：`channel` 为空、无 position、metadata 被丢弃 | `internal/serverapi/api_handler.go:96-101` | 补齐 metadata；文档写明两种形态 |
| P1-9 | `Message` 没有原始发布时间戳。信封 `time` 是发送时间，回放时是回放时间 | `service.proto:176-183` | 增加 `publish_time`（D15） |
| P1-10 | 批量操作里的单条失败不标明对象：订阅被 ACL 拒绝的错误只有一句“subscribe denied by ACL rule” | `internal/session/client.go:1225-1231` | `Error.metadata` 带 `channel`（D16） |
| P1-11 | （已改写）resume 的可用条件没有定义；resume 不成功时服务端采纳客户端传入的 `session_id` | `internal/session/session.go:617-626`、`internal/session/client.go:768-773` | 见下（D17、D18） |
| P1-12 | 未知或空信封直接 3501 断连；connect 之前的任何帧是 3500 | `internal/session/client.go:364-367`、`:325-328` | 见下（D19） |

P1-3 的清单：

| 字段或信封 | 证据 |
| --- | --- |
| outbound `survey_reply`（`OutboundMessage` 第 13 号） | 服务端从不构造 `OutboundMessage_SurveyReply`；Go SDK 注释称之为“legacy server echo”并忽略，TS SDK 的分发里没有这个分支 |
| `SubscribeAck.error` | 从不设置（`internal/session/client.go:1706-1714`）。`RECOVER_FAILED` 走 `recover_complete.error` 和顶层 `error` |
| `SubscribeAck.recover` 的 `RECOVER_STATE_FAILED` | 从不发出，文档也只列 NONE、PENDING、SKIPPED |
| `RpcReply.request_id` | 服务端填了，恒等于信封 ID（`internal/session/client.go:1451`）；两套 SDK 都按信封 ID 关联，没有人读它。死在消费侧 |
| `InboundMessage.time` | 服务端只在重构 Subscribe 消息时原样拷贝（`internal/session/namespace.go:144`），不读取 |
| `UserInfo` 的 `username`、`token`、`client_type`、`client_id` | 服务端只读 `id` 和 `namespace`（`internal/session/client.go:588-591`） |
| `RPCResponse.id` | `FromProtoReply` 不映射该字段（`internal/proxy/proxy.go:93-107`） |
| `legacy_presence_channel` | 在 `<channel>/__presence` 上发布另一套 JSON 格式（`internal/runtime/node.go:1921`、`:2010`、`:2045`）。内测期的 legacy 开关，发布后就是永久的第二套线上格式 |

P1-11 展开（2026-12-27 按新基线改写，独立复核后更正）：

- 连接断开（读错误、空闲超时、客户端主动关闭）后会话被彻底关闭：读循环退出时调用 `Session.Close`，空闲超时由心跳协程直接调用 `Close`，两者都删除订阅、presence、Hub 条目，并释放集群会话状态（`pkg/transport/ws/handler.go:75` → `internal/session/takeover.go:96-111` → `internal/session/session.go:617-626`、`:629-741`；空闲超时见 `internal/session/heartbeat.go:228-232`）。`Detach` 只有 `takeoverBy` 一个调用点（`internal/session/takeover.go:68`），只出现在同节点接管的交接瞬间。所以 `cluster.resume_window` 不是“断线后会话保留窗口”：它约束的是交接时留下的 Detached 会话，以及死亡清理最终释放会话的时间（`internal/runtime/cluster_repair.go:956`）。
- `resumed: true` 有三种来源：
  - (a) 旧连接在服务端视角仍然存活，连回同一个节点，走同节点接管。
  - (b) 旧连接在服务端视角仍然存活，连到集群里的另一个节点，走跨节点接管：新节点直接对租约做 CAS 并下发 takeover 命令，旧节点收到后以 3502 围栏旧连接（`internal/runtime/cluster_resume.go:159-185`、`internal/runtime/cluster_commands.go:390`）。这条路不等待任何超时。
  - (c) 集群模式下原节点异常退出（崩溃、kill -9）。新节点 CAS 后向旧节点发 takeover 命令，命令失败且旧节点的租约已不存在时，保留新的 CAS 继续恢复（`internal/runtime/cluster_resume.go:196-241`）。节点租约 `cluster.node_lease_ttl` 默认 20 s（`internal/runtime/cluster_repair.go:22`），所以节点死亡后大约 20 s 起可以接管；死亡清理要到 `resume_window`（默认 10 分钟，`internal/runtime/cluster_state.go:35`）之后才释放会话。命令失败而旧节点租约仍在的，以 `Redirect{SERVER_BUSY}` 加 3515 快速失败。
  - 节点租约到期不是接管的前置条件，只用来裁决失败的接管。初稿写的“租约 TTL 默认 600 s”已不成立。
- 服务端已经注意到旧连接断开之后，页面刷新、客户端正常关闭、网络切换后重连，拿到的都是新会话（`resumed: false`）。在服务端察觉之前重连，走的是上面的 (a) 或 (b)。SDK 靠客户端自己保存的订阅和 cursor 补回消息，不依赖这条路径。
- 恢复起点也变了：resume 时取快照偏移、已落盘偏移与客户端 cursor 三者的最大值，三者皆无才跳过，只带客户端 cursor 也会回放（`internal/runtime/recover.go:424-431`、`:473-489`）。`docs/protocol.md:192-194` 仍写着“只信服务端记录的偏移”，见 DOC-21。
- resume 不成功时，只要部署要求鉴权且连接通过了认证，服务端就把客户端传入的 `session_id` 作为新会话的 ID（`internal/session/client.go:644`、`:768-773`）；匿名模式下传入的 ID 被忽略（`:645-650`）。session ID 会出现在 presence 快照里，Server API 也按它寻址，等于允许已认证的客户端自选 ID。
- 文档对以上全部没有说明。

P1-12 展开：实测未知信封成员、只有 `{"id":"1"}` 的帧、以及 `{"id":"1","ping":null}` 都能解码成功但 envelope 为空，随后 3501。一个字段写成 null 的客户端 bug 会直接断连，而语法错误的 JSON 只是软错误。connect 前发 `ping` 得到的是 3500（“invalid token”），没有错误帧。

### 4.2　Server API

| ID | 问题 | 位置 | 建议 |
| --- | --- | --- | --- |
| P1-13 | `GetHistory` 不返回截断、gap、是否还有更多。broker 算出了 `Truncated` 和 `Gap`（`internal/stream/broker.go:177-183`），handler 只取 `Pubs()`；被裁剪或过期的历史看起来就是“空” | `internal/serverapi/api_handler.go:447-497`、`api.proto:140-142` | 加 `next_since`、`has_more`、`gap`（D20） |
| P1-14 | `GetPresence` 默认静默截断到频道策略上限（256），只有带 `presence.large_snapshot` 能力位的调用方拿到完整快照；响应里没有 `occupancy` 和 `truncated` | `internal/serverapi/api_handler.go:421-434`、`api.proto:121-123` | 与客户端快照同形 |
| P1-15 | `Survey` 看不到未应答者：没回答的 session 不出现在结果里，没有“询问了 N 个”；集群内某节点失败时产生一条 `session_id` 为空的 `SurveyResult`，广播本身失败时只返回本地结果 | `internal/runtime/node.go:1634-1652`、`:1544-1553`、`internal/survey/survey.go:117-160` | 加询问数 |
| P1-16 | `Disconnect.code` 未校验，原样下发；WebSocket 关闭帧只有 16 位 | `internal/serverapi/api_handler.go:228-231` | 校验取值范围 |
| P1-17 | 服务端发起的订阅不检查目标会话自身的 namespace，不受 `max_subscriptions_per_client` 约束，也不触发 `OnSubscribed` 钩子 | `internal/runtime/cluster_commands.go:309-328` | 与客户端路径对齐，或在文档里写明差异 |
| P1-18 | `add_history` 默认 false 表示不入历史；客户端 `transient` 默认 false 表示入历史，方向相反 | `internal/runtime/node.go:1110-1124`、`internal/session/client.go:1571` | 至少在 proto 注释和文档里写明 |

### 4.3　规范缺口

以下是 `docs/protocol.md` 必须有、现在完全没有的内容。条目里的现状描述可以直接作为文档素材。

#### P1-19　顺序与投递保证

2026-12-27 按新基线改写：S1M-17 把扇出改成了非阻塞，位点改由 writer 回填。

- 出站队列分两条 lane：Control（深 32）与 Data（深 256），始终优先取 Control（`internal/session/session.go:253-262`、`:295-316`、`:861-883`）。`publish_ack`、`subscribe_ack`、`unsubscribe_ack`、`connected`、`recover_complete`、`gap_notice`、`error`、`ping`、`pong`、`sub_refresh_ack` 是 Control；`publication`、`rpc_reply`、`survey_*`、`presence*`、`redirect` 是 Data。所以控制帧可以越过已排队的 `publication`；`publish_ack` 与自己那条消息的先后没有保证。
- handler 内的帧按序写出（`Send` 等待写确认）；并发发送者之间只有同类有序。
- 扇出是非阻塞的：发布路径把帧放进每个订阅者的队列即返回，不等写出（`internal/session/hub.go:403-424`、`:591-614`）。所以 `publish_ack` 只表示 broker 已接受并分配了 offset，不表示任何订阅者已经收到。
- 位点的含义：writer 在传输写成功之后，才把该帧的最大 offset 合并进这个 (channel, session) 的已投递检查点（`internal/session/hub.go:680-712`）。它是“最大的已确认传输写 offset”，不是客户端确认，v2 协议没有订阅端的确认；它也不是连续游标（`internal/session/hub.go:267-291`）。写失败或被丢弃的帧不推进位点，恢复时重发，所以投递语义是至少一次。
- 队列满不再阻塞发布者：Data 或 Control lane 满，直接以 3512 断开该订阅者（`internal/session/session.go:960`、`:1023`）。
- 同频道的 `publication` 有序。攒批现在默认开启，一帧可含同频道多条消息，始终不会跨频道合批（`internal/session/hub.go:403-412`）。
- 去重键是 `(stream_epoch, channel, offset)`，不是 `Message.id`。后者格式是 `<channel>-<offset>`（`internal/session/hub.go:28-34`），epoch 重置后会重复；transient 消息的 ID 是随机 UUID（`:37-47`），没有位点。
- transient 消息不入历史、不恢复、不推进已投递位点。

#### P1-20　限制值

默认值如下，均可部署调整：

| 项 | 默认 | 位置 |
| --- | --- | --- |
| 单帧上限（入站与出站，按各自编码后的字节数计） | 64 KiB | `internal/runtime/defaults.go:8`、`internal/session/session.go:933-938` |
| gRPC 客户端监听器的接收上限 | 同 `max_message_size` | `cmd/server/runtime.go:50-55` |
| 单次 Connect 或 Subscribe 请求的恢复条数（所有频道共享） | 1000 | `internal/runtime/defaults.go:17` |
| Server API `GetHistory` 的 `limit` 默认值（没有上限钳制） | 1000 | `internal/stream/defaults.go:5` |
| presence 快照条数 | 256，频道策略可调 | `internal/occupancy/defaults.go:7` |
| survey 单条应答与整个结果 | 4 KiB 与 256 KiB | `internal/survey/defaults.go:8`、`:13` |
| survey 超时 | 钳制到 [100 ms, min(策略上限或 5 s, 10 s)] | `internal/survey/defaults.go:18-26` |
| RPC 超时 | 30 s | `config-example.yaml:39` |
| 空闲超时与服务端 ping | 300 s，ping 默认关闭。检测周期是空闲超时的四分之一，实际窗口不超过 1.25 倍。服务端 ping 开启后，`ping_timeout` 默认等于 `ping_interval`，ping 未被应答立即以 3511 断开 | `config-example.yaml:28-31`、`internal/session/heartbeat.go:53-69`、`:113-114` |
| 每用户连接数 | 不限。超出以 3504 断开 | `internal/config/config.go:584`、`internal/session/hub.go:211-221` |
| 每客户端订阅数 | 不限。超出以 3505 断开，Connect 里初始订阅超限也一样 | `internal/config/config.go:585`、`internal/session/client.go:895-898`、`:1650-1654` |
| 每会话发布速率 | 不限。超出返回 `RATE_LIMITED` 错误帧 | `internal/config/config.go:586`、`internal/session/client.go:821-823`、`:1475-1479` |
| 客户端 survey | 每会话同时只能有一个在飞，限速每秒 1 次 | `internal/session/client.go:60`、`:1922-1928` |
| 广播攒批 | 32 条、16 KiB、8 ms；本地订阅者达到 256 才启用。默认开启，显式 `server.broadcast.enabled: false` 关闭 | `internal/config/config.go:413-422`、`:635-640` |
| presence 攒批 | 64 条、16 KiB、100 ms。默认关闭，写出 `server.presence_batching` 块即开启 | `internal/config/config.go:423-430`、`:760-764` |
| 准入控制 | 握手后尚未收到 `Connected` 的连接 5000 个，新建连接 1000 个每秒，总连接数不限 | `internal/config/config.go:580-583`、`:601-609` |
| 排空窗口 | `drain_window` 10 s，另有 5 s 关闭宽限；`retry_after_ms` 在 `[0, drain_window)` 内均匀抽取 | `internal/config/config.go:463-466` |
| 恢复限流（集群） | 并发 resume 2000 个，回放速率 50000 条每秒 | `internal/runtime/defaults.go:26`、`:31` |
| WebSocket 与 gRPC 的写出超时 | 10 s | `pkg/transport/ws/server.go:33`、`pkg/transport/grpc/transport.go:24` |
| 频道名长度 | 无限制 | — |

#### P1-21　断连通知的承载

- WebSocket 用关闭帧，code 加 reason；code 0 映射为 1000（`pkg/transport/ws/transport.go:124-133`）。
- gRPC、QUIC、KCP 没有关闭帧，先发一帧 `DISCONNECT_ERROR` 信封：`error.code` 是 `DISCONNECT_ERROR`，`type` 是 `transport_error`，`message` 是原因文本，数值码在 `metadata.disconnect_code`（`pkg/transport/framing/framing.go:174-193`）。QUIC 另以 application error code 携带数值码（`pkg/transport/quic/transport.go:81-83`）；KCP 只有信封（`pkg/transport/kcp/transport.go:66-83`）；gRPC 发完后以 OK 结束流（`pkg/transport/grpc/handler.go:86-91`）。
- 这帧是尽力而为：写出预算只有 1 s（`pkg/transport/framing/framing.go:29-31`）。订阅者的出站流已经拥塞时，信封可能整个丢失，客户端只看到传输层断开。
- Server API `Disconnect` 不填 `code` 时（proto 默认 0），WebSocket 客户端看到的是 1000 正常关闭，其他传输的信封里 `disconnect_code` 是 0（并入 P1-16）。
- 部分解决：`Redirect` 的帧序已写入文档，先 `Redirect`，再带断连码的关闭，最后关传输（`docs/protocol.md:204-222`）。各传输如何承载断连码，文档仍然只有 QUIC 一句（`docs/protocol.md:37`）。

#### P1-22　JSON 编码规则

以下均为实测，配置在 `protocol/marshaler.go:100-108`：

- 字段名输出 proto 原名（snake_case）；输入 snake_case 与 lowerCamelCase 都接受。
- 64 位整数输出为字符串，输入数字与字符串都接受。涉及 `time`、`Position.offset`、`PresenceEvent.gen`、`PresenceInfo.connected_at` 等全部 64 位字段。
- 默认值不输出：`replay: false`、`truncated: false`、`resumed: false`、`ephemeral: false` 在线上是缺字段，不是 `false`。
- 未知字段丢弃。未知信封成员也丢弃，结果就是 P1-12 的空信封。
- `payload.json` 必须是 JSON 对象。数组与标量解码失败，返回 `BAD_REQUEST`、`client_error`、“Failed to decode message”；要发数组或标量用 `text`。
- JSON 数字按 double 处理，超过 2^53 的整数在入口就丢精度（实测 `payload.json` 里的 `9007199254740993` 变成 `9007199254740992`）。
- 非零的枚举值输出为枚举名，如 `"recover":"RECOVER_STATE_NONE"`；零值不输出。
- 有一个例外不在上面的规则里：`DISCONNECT_ERROR` 信封的 `metadata.disconnect_code` 是 JSON 数字，不是字符串，因为它是 `Struct` 里的数值（`pkg/transport/framing/framing.go:180-182`）。
- 没有数据的 `payload: {}` 可以发布，订阅者收到 `"payload":{}`。
- WebSocket 协商到 `messageloop+proto` 时用二进制帧，其余用文本帧；客户端不提供子协议时按 JSON 处理。QUIC 与 KCP 的 ALPN 同理：只有 `messageloop+proto` 是二进制，其余（含未带 ALPN）都按 JSON（`protocol/streamframe.go:39-44`）。

#### P1-23　KCP 传输

`docs/protocol.md:5` 只列了 WebSocket、gRPC、QUIC。KCP 监听器（`transport.kcp.addr`）存在，Go SDK 也有接入（`sdks/go/kcp.go`）。线上格式与 QUIC 相同：TLS 之上的 4 字节大端长度前缀帧（`protocol/streamframe.go:46-58`），编码由 ALPN 协商（`pkg/transport/kcp/handler.go:54`）。KCP 是单条连接，没有 QUIC 那样的多路流，所以也没有“首流须在限定时间内打开”这一条；它只有 TLS 握手 10 s 超时（`pkg/transport/kcp/handler.go:23-28`）。FEC 分片数需要两端一致（`config-example.yaml:119-120`）。

#### P1-24　错误码表漂移

- `NAMESPACE_REQUIRED` 与 `NAMESPACE_MISMATCH` 已在生产路径发出（`internal/session/namespace.go:54`、`:41`），也写进了 `docs/protocol.md:557-558`，但 `errors.proto` 的注释表和 `error_codes_test.go:20-47` 的清单都没有它们。该测试自称守护“唯一码表”。
- `RATE_LIMITED` 写成“发布限速”，实际用在三处：发布限速（`internal/session/client.go:1479`）、同一会话已有 survey 在飞（`:1923`）、survey 限速（`:1927`）。
- `POLICY_DENIED` 写成“被频道策略阻止”，实际只在 presence query 路径发出（`internal/session/client.go:2180`）。
- `INTERNAL_ERROR` 的 `message` 会带内部错误文本（P0-7）。
- 复核时新发现：`DisconnectMessage` 的注释仍写断连码范围是 3500 至 3514（`pkg/transport/framing/framing.go:174-175`）。码表的副本又多了一处。

#### P1-25　版本演进规则

`connect.version` 只校验主代际（`internal/wire/version.go:19-23`），minor 与 patch 的含义没有定义。项目不要求向后兼容：服务端与两套 SDK 协同发布，旧 SDK 和混合版本集群都不支持（集群设计 §10 第 6 条）。这条规则只写在集群设计里，`docs/protocol.md` 没有，反而留着一句相反的承诺（DOC-12）。

建议在协议文档里写明：代际是唯一的兼容单位，闸门只看主代际，minor 与 patch 只是版本号；新增信封和字段随协同发布一起落地，不承诺旧客户端继续工作。与 D19 一起定。

### 4.4　与主流平台对照后新增的缺口

对照的口径与完整矩阵见 §9。以下是对照之后新发现的格式缺口，三项比照的都是 Ably、PubNub、Centrifugo 已经具备的线上字段。

| ID | 问题 | 位置 | 建议 |
| --- | --- | --- | --- |
| P1-26 | `Message` 没有发布者身份。服务端在发布路径上持有 user、client、session，但不附加；`Metadata` 由发布者自填，客户端可以伪造“发送者” | `service.proto:176-183`、`internal/session/client.go:1566-1568` | 服务端填写的 `client_info`（D23） |
| P1-27 | 历史只有两种回放方式：`fresh` 是全部，`cursor` 是按位点。没有最近 N 条，没有按时间；客户端不能不订阅就读历史；Server API 的 `GetHistory` 只有 `since` 加 `limit`，升序 | `internal/runtime/recover.go:401-464`、`internal/stream/broker.go:273`、`internal/stream/broker_memory.go:509-519` | `Subscription` 增加 `rewind` 与 `since_time`（D24） |
| P1-28 | presence 成员没有自定义数据，动作只有 join 与 leave | `service.proto:249-268` | 成员数据与 `UPDATE` 动作（D25） |

P1-27 展开：

- IM 进入会话的典型流程是“订阅、拉最近 20 条、从该处续传”。现在只有两条路：`fresh=true` 从头回放，单次上限 1000 条；或者带着已知的 `cursor`。新客户端两者都没有，恢复直接被跳过（`internal/runtime/recover.go:424-431`、`:461-464`）。
- 仓库自带的 chatroom 示例也绕不开。`/history [n]` 的意图是最近 n 条（`_examples/chatroom/cmd/goclient/main.go:12`），实现是后端转调 Server API 的 `GetHistory(since=0, limit=n)`（`_examples/chatroom/cmd/backend/main.go:193`），而两种 broker 都从最旧一条开始升序取前 n 条（`internal/stream/broker_memory.go:509-519`、`pkg/redisbroker/history.go:41`）。示例的 `/stats` 把这批结果直接标成“last 5 messages”（`_examples/chatroom/cmd/backend/main.go:172-174`）。
- 按时间回放和回填时间戳都具备条件：发布时间已经存储（`internal/stream/broker.go:52`），Redis broker 的 offset 高位是毫秒时间戳（`pkg/redisbroker/history.go:139`、`:145`；memory broker 是稠密序号）。

## 5. 协议变更清单

字段号是建议值，已与集群设计 §3.7 核对：`OutboundMessage` 的 20（`redirect`）与 21（`presence_batch`）、`Connect.cell_id = 8`、`Connected.cell_id = 6` 已被占用，并且已进入基线。下表的新增从 22 起，删除项不与它们冲突。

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
| P2-1 | `Unsubscribe` 复用 `Subscription`：token、ephemeral、recover、cursor、fresh 在退订里没有意义，`UnsubscribeAck` 原样回显 | `service.proto:116-118` |
| P2-2 | 跨包重名与重复：`client.v2.Publication` 是投递批次，`server.v2.Publication` 是发布请求，同名异义；`PresenceInfo`、`SurveyRequest`、`SurveyResult` 在 client 与 server 两个包各有一份 | `service.proto`、`api.proto` |
| P2-3 | 信封字段 `presence` 实为快照，与 `presence_event` 并列 | `service.proto:53` |
| P2-4 | 五个 proto 里只有 `errors.proto` 是纯英文，其余四个都夹有中文注释，`service.proto` 最多（47 行）；并且带内部代号与过期的进度说明（`:146-147`、`:73`、`:82` 的“设计 §3.x”“S1M-xx”，`:153`、`:272` 的“本 PR 不加发送点”，发送点其实都已合入）。生成的 godoc 与 JSDoc 会原样带出 | `service.proto` |
| P2-5 | `buf.yaml` 的 `breaking` 只开 `FILE`，是最弱的一档 | `buf.yaml` |
| P2-6 | 编码偏好顺序不一致：WebSocket 的子协议列表把 JSON 排在前，QUIC 与 KCP 的 ALPN 把 protobuf 排在前。客户端同时提供两种时，不同传输拿到不同编码 | `pkg/transport/ws/handler.go:36-40`、`protocol/streamframe.go:31-33` |
| P2-7 | 断连码表：3510 没有定义；3506 至 3509 标为保留但没有触发点；3502 的注释还是 Centrifugo 的“认证超时”语义，实际只用于会话被抢占；3503 自 S1M-15 起在服务端没有触发点，只剩 Server API `Disconnect` 显式指定这一条路，注释没有照此改写；3516 名为 `ServerDraining`，同时也用于 `WRONG_CELL` | `internal/wire/disconnect.go:49-54`、`:73-98`、`:55-60`、`:132-139` |
| P2-8 | 出站帧超限时对该订阅者静默丢弃，只记日志和指标，不推进位点。成因是编码膨胀（JSON 订阅者的 binary 变 base64）和攒批合帧；批量帧整批丢弃 | `internal/session/session.go:933-938`、`:999-1003`、`internal/session/hub.go:608-614` |
| P2-9 | `SurveyReply` 同时带 `error` 和 payload 时，payload 是 JSON 则 error 被清掉，是 text 或 binary 则保留。两套 SDK 从不同时设置两者 | `internal/session/client.go:2034-2046` |
| P2-10 | 代理面的两处缺口：`AuthenticateRequest` 带 `remote_addr`，但没有 HTTP headers 与 query，Cookie 或查询串鉴权无法接入；连接期间没有重新鉴权的路径，第二个 connect 是 3501 | `proxy.proto:52-58` |
| P2-11 | SDK 侧：Go SDK 默认不自动重连（`AutoReconnect: false`，`sdks/go/options.go:115`），TS SDK 默认开启（`sdks/ts/src/client/options.ts:71`）；挂起的 `Redirect` 只有自动重连循环会消费（`sdks/go/client.go:2587`、`sdks/ts/src/client/client.ts:1097`），应用自己发起的重连不等待也不改拨；TS SDK 没有 publish token 选项（Go SDK 有 `WithPublishToken`，`sdks/go/client.go:1721`）；两套 SDK 都不按位点去重（`sdks/go/client.go:1020-1042`、`sdks/ts/src/client/client.ts:811-834`）；Go SDK 不读 `connected.resumed`，TS SDK 读；TS SDK 不解析 `DISCONNECT_ERROR`（目前只走 WebSocket，不受影响） | `sdks/go`、`sdks/ts` |
| P2-12 | 其他文档同步 | 见下表 |
| P2-13 | 发布者无法排除自己：Ably 的 `echoMessages`、Pusher 的 `socket_id`、MQTT 的 No Local 都有；发布路径对所有订阅者扇出，没有排除。presence 事件会排除当事会话；survey 的“排除自己”是节点级的，只让发起节点不被命令总线重复执行，发起 survey 的会话自己照样收到 `survey_request`（`internal/runtime/node.go:1521`）。建议 `Publish.exclude_self` | `internal/session/hub.go:429`、`internal/runtime/node.go:1521` |
| P2-14 | 没有每条消息的 TTL，只有频道级 `history_ttl`。可评估 `Publish.ttl_ms` | `config-example.yaml:147` |
| P2-15 | 客户端一帧只能发一条信封，没有批量发布。可评估批量信封 | `pkg/transport/ws/handler.go:113-114` |
| P2-16 | 消息没有事件名；可以用 `content_type` 或 `Metadata` 变通。可评估 `Message.event` | `service.proto:176-183` |
| P2-17 | ROADMAP 与 v1.0 设计里的预留号已经不存在：`PresenceStatsQuery` 的入站 13 现在是 `presence_query`，`PresenceStats` 的出站 16 现在是 `presence_event`，`PresenceEvent` 的 4 现在是 `gen`。ROADMAP 仍写着 proto `reserved`。需要更新 ROADMAP，重新决定预留方式 | `docs/design/v1.0-platform-gaps.md:532-537`、`:561`、`:1399-1400`；`ROADMAP.md:202`；`service.proto:32`、`:54`、`:267` |

P2-12 的清单：

| 文档 | 位置 | 问题 |
| --- | --- | --- |
| `docs/developer/02-configuration.md` | `:581` | 写“按配置顺序求值，首个匹配的代理生效”；路由自 P1-15 起是最具体者胜（`internal/proxy/router.go:88-113`） |
| 同上 | `:628-631` | 四个 On* 钩子都写成“与连接同名的代理（即鉴权所用代理）”；只有 `OnConnected` 如此（P0-5） |
| `docs/developer/03-server-api.md` | `:400` | 称服务端订阅“与客户端主动订阅等价的完整订阅路径”（P1-17） |
| 同上 | `:509` | 称 `GetPresence` 的截断“经 `occupancy` 计数表达”；响应里没有 `occupancy`（P1-14） |
| `sdks/go/README.md:110`、`sdks/go/MIGRATION_GUIDE.md:94` | — | 断连码范围写成 3500 至 3513，代码已到 3516 |
| `protocol/proxyserver/handler.go:9-11`、`mux.go:24-27` | — | 称 RPCMux 与服务端路由器语义相同（首个匹配胜）；服务端已改为最具体者胜 |
| `internal/occupancy/defaults.go:3-5`、`README.md:282` | — | 仍提 `Connected.presence`、`connected.presence` |

## 7. `docs/protocol.md` 勘误

| ID | 位置 | 现文 | 实际 |
| --- | --- | --- | --- |
| DOC-1 | `:619` | 快照随 `connected.presence` 与 `subscribe_ack.presence` 下发 | `Connected` 没有 presence 字段，connect 时的快照是 `Connected` 之后独立的 `presence` 信封（`internal/session/client.go:1011-1014`）。`subscribe_ack.presence` 这一半是对的 |
| DOC-2（已解决） | `:624` | `server.presence.cluster_emit: true` 开启跨节点事件 | 已改写为“occupancy 事件始终经 live bus 跨节点，旧开关已移除”（S1M-20） |
| DOC-3 | `:487` | 通过 `server.channels` 开启 survey | 配置现为 `server.authorizer`（`config-example.yaml:58-81`） |
| DOC-4 | `:359`、`:382`（全文仅此两处） | `"offset": 42` | `"offset": "42"`。所有 64 位整数都是字符串（P1-22） |
| DOC-5 | `:378` | `"id": "msg-uuid"` | `<channel>-<offset>`；transient 为 UUID（`internal/session/hub.go:28-47`） |
| DOC-6 | `:288-296` | gap 且不足上限时 `truncated` 为 false | 空批次带 gap 时为 true（`internal/runtime/recover.go:370-374`） |
| DOC-7 | `:189-190`、`:309-317` | 只有两种情况从头回放；起点清单共四条，其中从头回放的两条不全 | 还有请求里的 cursor epoch 与当前不符，resume 与非 resume 都适用；resume 的起点自 S1M-13 起是三者取最大（`internal/runtime/recover.go:402-421`、`:456-459`、`:473-489`） |
| DOC-8 | `:138` | `client_id` 必填 | 服务端不校验，Go SDK 默认传空串 |
| DOC-9 | `:5` | 传输为 WebSocket、gRPC、QUIC | 还有 KCP（P1-23） |
| DOC-10 | `:562`、`:564` | `POLICY_DENIED` 为策略阻止；`RATE_LIMITED` 仅发布限速 | 见 P1-24 |
| DOC-11（已解决） | `:587` | 3503 的用例是 shutdown drain | 已改写为“保留定义，停机排空自 S1M-15 起用 3516”（S1M-20）。新文案里的内部代号并入 DOC-19 |
| DOC-12 | `:319-321` | “忽略新字段的旧客户端仍可工作” | 项目不要求向后兼容 |
| DOC-13 | `:60` | ID 回显到“对应的响应” | 见 P0-4 |
| DOC-14 | `:305-307` | `SubscribeAck.recover` 只有三种取值 | 枚举还有 `RECOVER_STATE_FAILED`，线上不发（P1-3） |
| DOC-15 | `:75`、`:89` | `sub_refresh` 是“刷新订阅 token” | 请求里没有 token（P1-6） |
| DOC-16 | `:136-143`、`:336-366` | Connect 与 Publish 的字段说明 | Connect 表已补 `cell_id`；仍缺 `client_type`、`caps`。Publish 没有 `token`、`transient`、`idempotency_key`、`metadata` 的说明 |
| DOC-17 | `:168-203` | Session Resumption | 新增了跨 Cell 恢复；可用条件、`resumed: false` 的含义、session ID 的采纳仍没有说明（P1-11） |
| DOC-18 | `:9-25` | WebSocket 协商 | 未提不提供子协议时的行为，未提 `permessage-deflate` |
| DOC-19 | `:3`、`:73`、`:282`、`:478`、`:551`、`:579`、`:587`、`:596`、`:631` | — | 内部代号（KD-K31、PR-KA-D6、B3、PR-07、S1M-15）、内部常量名（`MaxRecoveredPublications`）、源码路径与文件名（`errors.proto` 的路径、`internal/wire/disconnect.go`、`client.go`、`disconnectOnConnectError`）对外没有意义 |
| DOC-20 | 全文 | — | 缺 P1-19、P1-23、P1-25 三项规范的任何内容。P1-20 与 P1-22 不是完全没有：survey 的上限与超时（`:497-509`）、presence 快照上限（`:619`）是写了的，子协议到帧类型的映射（`:13-17`）和 2^53 的提醒（`:423-425`）也有；缺的是成体系的规则。断连的承载只有 QUIC 一句（`:37`），WebSocket 与 gRPC 没有（P1-21） |
| DOC-21 | `:192-194`、`:309-317` | resume 时“只信服务端记录的偏移，没有记录就跳过，从不从头回放” | S1M-13 之后 resume 的起点是快照偏移、已落盘偏移、客户端 cursor 三者取最大，只带客户端 cursor 也会回放；cursor epoch 与当前不符时从头回放（`internal/runtime/recover.go:402-431`、`:473-489`） |
| DOC-22 | `:504-505` | Server API 的 `Survey` 不受 `max_survey_subscribers` 上限约束 | 没有 `survey.bypass_gate` 能力位的调用方同样受上限约束，超出返回 `ResourceExhausted`（`internal/serverapi/api_handler.go:155`、`:163-164`） |
| DOC-23 | `:533` | 入站 `Pong` 会刷新 presence 与集群会话租约（至多每 10 s 一次） | S1M-10 之后 `handlePong` 只更新活跃时间戳；会话租约不再有 TTL，也不再靠心跳续期（`internal/session/client.go:1820-1829`） |

## 8. 保持不动的部分

以下设计明确且有实现支撑，本次不需要改：

- `Position` 用 optional offset、禁止 0 表示未设置；`GapReason` 与 `truncated`、`gap` 正交。
- 命名空间在单一分发入口集中校验（`internal/session/namespace.go`）。
- 版本闸门 fail-closed，在暂存 session ID 和鉴权之前执行。
- 控制帧与数据帧双 lane，以及慢消费者的处理。
- 多数代理路径的固定模板错误、gRPC、QUIC、KCP 流处理里的 panic 恢复、帧长上限、解压炸弹防护。WebSocket 读循环自己没有 `recover()`，靠的是 `net/http` 每连接的 panic 恢复（`pkg/transport/ws/handler.go` 全文无 `recover`）。
- 排空协议：`Redirect{DRAIN}` 经阻塞发送、拿到写确认之后才以 3516 关闭（`internal/runtime/node.go:550-595`），两套 SDK 的处理一致。例外见 P0-1：排空瞬间队列已满的会话先被 3512 关闭，收不到 `Redirect`。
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
| 12 | Presence 快照与事件 | Pusher、Ably、PubNub、Centrifugo 都有；Socket.IO 没有 | 快照、`presence_event`（开启攒批后合为 `presence_batch`）、`presence_query`，带 `user_id`、`client_id`、`session_id` | 覆盖；超过 256 条只截断，无分页 | — |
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

2026-12-27 维护者“开工”时没有逐条裁决。下表除 D1、D3、D22 外，“建议”一栏即视为裁决结果；实施拆分见 §11。

| ID | 决策点 | 选项 | 建议 |
| --- | --- | --- | --- |
| D1 | 停机断连码（P0-1） | — | 已落地，无需再裁。S1M-15 之后停机排空是 `Redirect{DRAIN}` 加 3516，不再是协议发布的前置依赖 |
| D2 | `idempotency_key`（P0-2） | A 删除；B 实现，按 `(channel, key)` 在一个窗口内去重，Ably 与 JetStream 的窗口都是 2 分钟；C 保留字段，在 proto 注释和协议文档里写明当前忽略 | B。IM 主场景需要断线重发不重复，Ably 与 JetStream 都有先例。发布前来不及实现就选 C，现状是连“忽略”都没有说明 |
| D3 | `caps`（P0-3） | A 删除两个 caps 字段；B 定义闭集并校验 | A，集群设计已裁决，待随协议修订实施 |
| D4 | 异步 survey 失败的关联（P0-4） | A worker 的错误帧回显请求的信封 ID；B 在 `Error.metadata` 里带 `request_id`；C 失败也走 `survey_result.error` | A。规则最简单：任何请求的失败都是带请求 ID 的顶层 `error` |
| D5 | 信封 ID 的规范（P0-4） | — | 写入文档：响应请求的帧都带请求 ID，一个请求可对应多帧；服务器主动帧带服务端生成的 UUID，仅用于日志关联；去重用位点。需要一并定下 `survey_result` 成功帧：让它也回显请求 ID，还是明确声明它只按 `request_id` 关联 |
| D6 | 钩子字段（P0-5） | A 保留 `username`，统一填 user ID；B 改为显式字段，`OnDisconnected` 增加断连码与原因；C 在 B 之上给钩子分配独立的方法名 | B 加 C |
| D7 | HTTP 代理的方法判别（P0-6） | A 路径后缀，如 `POST <endpoint>/subscribe_acl`；B 请求头 `X-MessageLoop-Method`；C 请求体包装成带 method 字段的对象 | A |
| D8 | 内部错误文本（P0-7） | — | 统一固定文案，原文只进日志；`Error.message` 在文档里声明不属于契约；Server API 增加 status 映射 |
| D9 | `PublishResponse`（P0-8） | A 逐条、逐目标的结果，含 position 与 error；B 只返回失败的 id 列表 | A，形状见 §5 |
| D10 | 频道语法（P1-1） | A 每段 1 至 64 字符，字符集 `[A-Za-z0-9_-]`，整串不超过 255 字节，`*` 与 `**` 只能是完整的一段；B 只加长度上限，不限字符集 | A。依赖：先删 legacy presence channel（它用 `/`）；上线前审计现有频道名和服务端内部使用的频道名 |
| D11 | `PresenceEvent.action`（P1-2） | A enum；B 保持 string 并声明取值闭集 | A |
| D12 | 服务端发起的订阅变更（P1-5） | A 新增 `subscribed` 与 `unsubscribed` 信封，带 `reason`；B 保持静默，写入文档 | A |
| D13 | `SubRefresh`（P1-6） | A 请求改为携带 channel 加 token 的订阅列表，ack 返回被吊销的频道，后端故障不吊销；B 删除 `SubRefresh`，吊销交给 Server API；C 保持现状，写入文档 | A。SDK 已暴露该接口，“刷新 token”却带不了 token，名不副实 |
| D14 | `PublishAck.id` 与 `Message.id`（P1-7） | A 更正注释并写入文档；B `PublishAck` 改为返回消息 ID | A。发布者可以由 position 推出消息 ID。Server API 的 `Publication.id` 要么下发给订阅者，要么从 `GetHistory` 里去掉，不能只在一条路径上出现 |
| D15 | `Message.publish_time`（P1-9） | A 增加；B 不加，由应用放进 `metadata` | A |
| D16 | 错误信封的主体（P1-10） | A 约定 `Error.metadata` 的键（`channel`、`request_id`、`disconnect_code`）并登记成表；B 给 `Error` 增加可选的 `subject` 字段 | A，不改线格式。已有两处先例可以直接登记：订阅还原失败的 `RECOVER_FAILED` 在 metadata 里带 `channel`（`internal/session/client.go:996-1007`），`DISCONNECT_ERROR` 带 `disconnect_code` |
| D17 | 自选 session ID（P1-11） | A 服务端始终生成 session ID，客户端传入的只用于匹配 resume；B 保持采纳，写入文档 | A |
| D18 | resume 语义（P1-11） | A 文档写明现状；B 增加“客户端正常断线后的会话保留窗口”，属独立设计 | 现在选 A。文档要写的现状以 P1-11 展开为准，注意 `resumed: true` 有三种来源，其中对活节点上会话的跨节点接管不依赖任何超时。集群设计已经落地恢复检查点与节点死亡后的恢复窗口，但正常断线后仍立即释放会话；B 另议 |
| D19 | 未知与空信封（P1-12） | A 保持 3501，写入文档；B 改为 `BAD_REQUEST` 软错误，不断连；connect 前的帧同样改 3501 并带错误帧 | B |
| D20 | Server API 读接口的结果完整性（P1-13 至 P1-15） | — | `GetHistory` 加 `next_since`、`has_more`、`gap`；“最近 N 条”与读取方向见 D24。`GetPresence` 加 `occupancy`、`truncated`；`Survey` 加询问数 |
| D21 | 死字段清理（P1-3） | A 全部删除并 `reserved`；B 保留其中一部分（请指定） | A |
| D22 | 协议代际 | A 保持 2；B 升 3 | A。2.0.0 就是首个对外代际。集群设计新增的信封与字段也没有升代际，与此一致 |
| D23 | 发布者身份（P1-26） | A `Message` 增加服务端填写的 `client_info`，含 `user_id`、`client_id`、`session_id`，Server API 发布的消息不带；B 不加，文档建议应用自己放进 `metadata`；C 加，但按频道策略决定是否附带 | A。Ably、PubNub、Centrifugo 都带；`metadata` 可以伪造；字段存在之前写入的历史无法回填 |
| D24 | 历史读取方式（P1-27） | A `Subscription` 增加 `rewind`（最近 N 条）与 `since_time`（某时刻之后），回放结束后进入实时；B 新增不订阅的历史查询信封；C A 加 B | A 先做，B 视需要再议。Server API 的 `GetHistory` 同步补“最近 N 条”与读取方向 |
| D25 | presence 成员数据（P1-28） | A `PresenceInfo` 增加 `data`，动作增加 `UPDATE`，新增入站 `presence_update`；B 保持现状，自定义状态用 `transient` 发布 | A。IM 是主场景；Ably、PubNub、Centrifugo 都有 |
| D26 | 定位边界 | 消费者组与工作队列、端到端确认、保留消息、移动推送、消息编辑与撤回、遗嘱，逐项决定写进 ROADMAP 的非目标还是排期 | 前四项写进非目标；编辑与撤回写成“发布新消息并用 `Position` 引用”的约定；遗嘱保留在 v1.x |

## 11. 实施计划

2026-12-27 维护者“开工”。§10 里除 D1、D3、D22 外的决策没有逐条裁决，一律按“建议”一栏执行；对某条另有裁决时只回退对应的 PR。

### 11.1 拆分原则

- **每个 PR 自洽**。删除或改型字段会让引用它的代码编译失败，所以没有“只改 proto”的 PR：一个 PR 把同一主题的 proto、服务端、两套 SDK 一并改到位，落地后 `go build ./...`、两套 SDK 构建与测试全绿。不要求向后兼容，不做过渡期。
- **涉及线格式的决策各自成一个 PR**，可以单独回退；不涉及线格式、只改行为的修正合并进 PRR-02。
- **按热点文件串行**：`proto/messageloop/client/v2/service.proto`、`internal/session/client.go`、`internal/session/hub.go`、`internal/runtime/recover.go`、`sdks/go/client.go`、`sdks/ts/src/client/client.ts`、`sdks/ts/src/message/converters.ts`、`docs/protocol.md`。文件面不相交的 PR 并行。注意“文件面不相交”仍可能共享 Go 包（如 PRR-02 与 PRR-05 都落在 `internal/runtime`）：一方的测试会编译另一方改到一半的文件，并行派发提示里必须带“编译错误若位于自己文件面之外，等待 30 秒重试两次再报告”。
- **子代理实现，主代理验收**。子代理不提交；每个 PR 的验收是范围对照规格、相关包测试、`-race` 三包（redisbroker、runtime、session）、`golangci-lint` 0。
- **文档统一在 PRR-15 收口。** `docs/protocol.md` 几乎每个 PR 都会碰，并行必然冲突，而 PRR-15 本来就要重写它。所以前面的 PR 不改 `docs/**`（PRR-01 同步错误码表的两行除外），代价是每个 PR 的完成报告必须列出“它改变了哪些对外事实”，连同被它改旧的 proto 注释，PRR-15 据此一次改完文档并重新生成。`AGENTS.md` 与 `CLAUDE.md` 不在任何 PR 的文件面内：PRR-15 把其中过时的事实列在报告里，由维护者决定。
- **生成纪律。** `buf generate` 用五个远程插件，匿名额度 10 次/小时、全战役共用。每个改 proto 的 PR 最多 2 次（proto 全部改完、`buf lint` 为 0 之后一次，返工再一次），完整生成，不带 `--path` 与 `--clean`。同一个工作树里同一时刻只能有一个 PR 在改 proto，否则一方生成时会把另一方改到一半的 proto 一起编进产物（见 11.3）。
- **登记清单。** 三类改动有强制登记：新增入站信封变体要进 `internal/session/dispatch_precheck_test.go:35-49` 的清单；新增 Server API 的 RPC 或请求字段要在 `internal/serverapi/scope.go` 分类（`rpcScopeRegistry`、`scopeFieldHandled`、`scopeFieldExempt`），`internal/serverapi/census_test.go` 会强制；新增或删除错误码要同时改 `errors.proto` 的注释、`error_codes_test.go`、`docs/protocol.md` 三处。
- **共享资源的互斥。** 并行的子代理共用一个 Redis 与一个工作树。凡是用到 Redis 的测试、jest、`buf generate`，一律包在 `flock -w 3600 /tmp/messageloop-campaign.lock ` 里执行（本机 util-linux 的 flock 不支持 `--` 分隔符，直接跟命令）；Redis 的 DB 0 至 15 已全部占用，不取新号，同包顺序复用，每测 FlushDB，不用 `t.Parallel`。主代理的验收电池同样持锁，且不与实施子代理的测试重叠。

### 11.2 PR 清单

规模是子代理的墙钟预估：S 约 35 至 50 分钟，M 约 50 至 70 分钟，L 70 分钟以上。

| 编号 | 内容 | 决策与条目 | 文件面 | 依赖 | 规模 |
| --- | --- | --- | --- | --- | --- |
| PRR-01 | proto 注释改英文并去掉内部代号与过期进度说明；删除四条已不起作用的 lint 指令，补包级注释，让五个 swagger 的标题有意义；错误码表补 `NAMESPACE_*`、更正 `RATE_LIMITED` 与 `POLICY_DENIED` 的说明；断连码表注释更正；`PublishAck.id` 的注释更正；`buf breaking` 提到 `WIRE_JSON` | P2-4、P2-5、P2-7（注释）、P1-24；D14（注释）；SDK 文档的码范围（P2-12）；DOC-10 | 五个 `.proto`（仅注释）、`error_codes_test.go`、`internal/wire/disconnect.go`（注释）、`pkg/transport/framing/framing.go`（注释）、`buf.yaml`、`sdks/go/README.md`、`sdks/go/MIGRATION_GUIDE.md`、`docs/protocol.md`（错误码表两行），以及重新生成的产物 | — | S |
| PRR-02 | 会话层收口：worker 发出的帧回显请求 ID；内部错误用固定文案；Server API 的 Go 错误映射为 gRPC 状态码；按频道的错误在 `metadata` 里带 `channel`；未知与空信封改为软错误、connect 前的帧改为 3501 并带错误帧；服务端不再采纳客户端传入的 session ID；`SurveyReply` 不再清掉 error | D4、D5、D8、D16、D17、D19；P0-4、P0-7、P1-10、P1-12、P2-9 | `internal/session/client.go`、`internal/runtime/recover.go`、`internal/serverapi/api_handler.go`，及三者的测试 | 01 | M |
| PRR-05 | 频道语法定稿；删除 legacy presence channel | D10、D21（legacy）；P1-1 | `pkg/topics/{matcher,namespace}.go`（九处语法校验调用点——多为 `ValidateTopic`，`ValidateChannel` 在 `internal/serverapi/scope.go` 三处——只需核对既有字面量不被新语法拒绝：`internal/authz/authorizer.go`、`internal/channel/interest.go`、`internal/config/config.go`、`internal/session/hub.go`、`internal/stream/broker_memory.go`、`pkg/redisbroker/redis.go`）；legacy presence 的引用面：`internal/channel/channel_policy.go`、`internal/config/config.go`、`internal/runtime/node.go` 与 `presence_test.go`、`internal/occupancy/presence_event.go`、`config-example.yaml`、`cmd/server` 的 env 键一致性测试、新语法普查后违规的代码字面量；相关测试 | 01 | M |
| PRR-06 | 代理钩子带显式身份（session、user、client、client_type、namespace），`OnDisconnected` 带断连码与原因，四个钩子有独立的方法名；HTTP 代理按方法加路径后缀；`AuthenticateRequest` 带 HTTP headers 与 query（鉴权缓存的键仍是 `sha256(token)`，不随 headers 与 query 变化） | D6、D7；P0-5、P0-6；P2-10（headers 与 query）；P2-12（proxyserver 注释） | `proxy.proto`、`internal/proxy/**`、`protocol/proxyserver/{handler,server}.go` 与测试、`internal/session/{client,session,transport}.go`（`Transport` 接口加 headers 与 query 的访问器）、`pkg/transport/{ws,grpc,quic,kcp}/` 的握手处、十三个含 Proxy 替身的测试文件、`sdks/go/example/proxyserver/main.go`、`_examples/chatroom/cmd/backend/main.go`，以及重新生成的产物 | 02 | L |
| PRR-07 | 历史读取模型（最近 N 条、读取方向、是否还有更多；按时间留给 PRR-11 的客户端 `since_time`）与 Server API 结果完整性（`PublishResponse` 逐条结果、`GetHistory` 分页与 gap、`GetPresence` 的 occupancy 与 truncated、`Survey` 的询问数、`Disconnect.code` 校验、定向消息带 metadata）；`Publication.id` 不再出现在 `GetHistory` | D9、D20、D14；P0-8、P1-8、P1-13 至 P1-16 | `proto/messageloop/server/v2/api.proto`、`internal/stream/**`、`pkg/redisbroker/history.go`、`internal/serverapi/**`（含 `scope.go` 的清单登记）、`internal/survey`、`internal/runtime`（survey asked 的集群管道），以及重新生成的产物 | 02、06 | L |
| PRR-08 | 删除死字段与 `caps`；`Unsubscribe` 改为 `channels`；`PresenceInfo` 下沉到 shared；outbound `presence` 改名 `presence_snapshot`；`client.v2.Publication` 改名 `MessageBatch`（`server.v2.Publication` 保留——PRR-07 刚把语义写进 `PublicationResult`，§5 变更表本就未列双包改名）；`UserInfo` 删除未使用字段；`Connected.subscriptions` 回填 `ephemeral` | D21、D3；P0-3、P1-3、P1-4、P2-1、P2-2、P2-3 | `service.proto`、`types.proto`、`api.proto`、`proxy.proto`、`internal/session`、两套 SDK、`_examples/chatroom`（goclient、e2e、web 的 unsubscribe 调用）、`sdks/go/example/proxyserver`，以及重新生成的产物 | 07 | L |
| PRR-09 | Presence：`action` 改枚举；成员带 `data`；新增 `UPDATE` 动作与入站 `presence_update` | D11、D25；P1-2、P1-28 | `service.proto`、`internal/occupancy`、`internal/runtime`（presence）、`pkg/redisbroker`（presence）、`internal/session`、两套 SDK、动作字符串的三个外部引用处（`cmd/loadgen/presence.go`、`_examples/chatroom/cmd/goclient/main.go`、`_examples/chatroom/web/src/main.ts`），以及重新生成的产物 | 08 | L |
| PRR-10 | 消息带发布者身份与发布时间（随历史持久化） | D15、D23；P1-9、P1-26 | `service.proto`、`internal/session/hub.go`、`internal/runtime`、`internal/stream`、`pkg/redisbroker`（序列化）、两套 SDK，以及重新生成的产物 | 09 | M |
| PRR-11 | 服务端发起的订阅与退订通知客户端；`Subscription` 增加 `rewind` 与 `since_time`；服务端发起的订阅走与客户端一致的校验 | D12、D24；P1-5、P1-17、P1-27 | `service.proto`、`internal/runtime/{recover,cluster_commands,node}.go`、两套 SDK，以及重新生成的产物 | 10 | L |
| PRR-12 | `SubRefresh` 重定形状：请求带 channel 与 token，ack 返回被吊销的频道，后端故障不吊销 | D13；P1-6 | `service.proto`、`internal/session/client.go`、两套 SDK，以及重新生成的产物 | 11 | M |
| PRR-13 | 发布选项：`exclude_self`（在按订阅者入队的循环里过滤，发布者自己的位点仍要推进）；`idempotency_key` 的实现（按 `(channel, key)` 在 2 分钟窗口内去重） | D2；P0-2、P2-13 | `service.proto`、`internal/stream`、`pkg/redisbroker`、`internal/session`、`internal/runtime`、两套 SDK，以及重新生成的产物 | 12 | L |
| PRR-14 | SDK 补齐：TS 的 publish token 选项；Go 读 `connected.resumed`；TS 解析 `DISCONNECT_ERROR`；两套 SDK 可选的按位点去重 | P2-11 | 两套 SDK | 13 | M |
| PRR-15 | 文档收口：`docs/protocol.md` 重写（§7 全部勘误，加上顺序与投递、限制值、断连承载、JSON 规则、KCP、不做兼容的规则、resume 的三种来源）；开发文档对齐；ROADMAP 的非目标与预留号说明 | DOC-1 至 DOC-23；P1-18 至 P1-25；P2-12、P2-17；D18、D26 | `docs/**`、`README.md`、`ROADMAP.md`、两套 SDK 的 README | 全部 | L |

### 11.3 串并行

1. **PRR-01 先单独落地。** 它重新生成全部 proto 产物，期间不能有别的 PR 在构建。
2. **PRR-02 与 PRR-05 并行。** 前者在 `client.go`、`recover.go`、`api_handler.go`，后者在 `pkg/topics`、`internal/channel`、`internal/config`、`node.go` 的 legacy 分支，文件面不相交。
3. **PRR-06 与 PRR-07 串行（06 → 07）。** 原计划并行，但两者都要改 proto 并重新生成：同一个工作树里一方生成时会把另一方改到一半的 proto 一起编进产物，破坏“每个 PR 的产物 diff 自洽”。06 的文件面更大，先走；07 在 06 验收后派发。
4. **PRR-08 起沿 `service.proto` 与两套 SDK 串行**：08 → 09 → 10 → 11 → 12 → 13 → 14。
5. **PRR-15 最后。**

### 11.4 不在本次范围

以下条目文档里只陈述现状、没有建议项，本次不改行为，由 PRR-15 如实写进文档：P2-6（WebSocket 与 ALPN 的编码偏好顺序不一致）、P2-8（出站帧超限时静默丢弃）、P2-10 的重新鉴权路径、P2-14 至 P2-16（每条消息的 TTL、批量信封、事件名，均为“可评估”）。

### 11.5 进度

| PR | 状态 | 提交 |
| --- | --- | --- |
| PRR-01 | 已验收（2026-12-27；范围=规格、产物 diff 仅注释与描述、`buf lint` 0、重新生成零漂移、码表测试绿、三模块 build/vet、tsc、lint 0；留在工作树未提交） | — |
| PRR-02 | 已验收（2026-12-27；diff 与规格逐条吻合、固定文案零原文泄漏、合并电池全绿含 `-race` 三包与 lint 0） | — |
| PRR-05 | 已验收（2026-12-27；语法实现逐条对应、legacy 零残留、普查修掉 2 处违规字面量、合并电池全绿） | — |
| PRR-06 | 已验收（2026-12-27；proto 形状=§5 草案、身份/方法名/路径后缀/WS 捕获逐项核过、五包+`-race` 三包+proxyserver `-race`+tsc+lint 0、重生成后产物为规范态） | — |
| PRR-07 | 已验收（2026-12-27；proto 形状=§5 草案、limit+1 精确分页、六包+`-race` 三包+tsc+lint 0、重生成后产物为规范态；`POLICY_DENIED` 注释因 add_history 拒绝复用而再度过时，挂 PRR-15） | — |
| PRR-08 | 已验收（2026-12-28；reserved 卫生全合规、`MessageBatch` 只改消息名不动信封字段名、四包+`-race` 三包+双 SDK（jest 137 过）+lint 0；验收时抓到测试替身 `presenceLeaveCalls` 的并发 append data race——`closeTerminal` 的 16 路清退池点亮，主 agent 修复（`presenceMu`）后 `-race` 四连绿） | — |
| PRR-09 | 已验收（2026-12-28；枚举裸值名 `JOIN/LEAVE/UPDATE`（规格 §2 线上契约优先于 §5 草案代码块，`ENUM_VALUE_PREFIX` 豁免）经主 agent 裁定认可；五包+`-race` 三包+lint 0+漂移干净；`GetPresence` 带 `data` 由补充修改闭环；jest 140/140 为子代理摘要，未复跑） | — |
| PRR-10 | 已验收（2026-12-28；`publish_time=7`/`client_info=8` 落位、`stream.ClientInfo` 值结构与 Redis `ci` 键、回放还原原始时间有 24h 前存储时间的钉死断言；五包+`-race` 三包+lint 0+漂移干净；jest 143/143 子代理摘要） | — |
| PRR-11 | 已验收（2026-12-28；信封 22/23 与 `rewind=7`/`since_time=8`、`HistorySinceTime` 进 broker 接口、钳制/truncated 与位点优先语义经 diff 审查核实、服务端发起订阅的命名空间对齐；四包+runtime+`-race` 三包+lint 0+漂移干净。完成报告因子代理的监控噪音循环未送达，验收以 diff 与主 agent 电池为准） | — |
| PRR-12 | 已验收（2026-12-29；`items` 复用 tag 1 仅保留旧名、三分语义与 `teardownSubscription` 共享重构落位、四类入参拒绝全带 metadata.channel；session+runtime+`-race` 三包+lint 0+漂移干净+jest 152/152 复跑确认） | — |
| PRR-13 | 已验收（2026-12-29；`IdempotentBroker` 能力接口 + Redis 原子脚本 check-and-claim+commit（比规格的两步式更严谨）、键含 p/t kind 段、检查点 `MergeMaxWrittenOffset` 推进、audit 测试断言反转；四包+`-race` 三包+lint 0+漂移干净+jest 155/155 亲跑） | — |
| PRR-14 | 已验收（2026-12-29；净改动全在 `sdks/`——`OnConnectedEvent` 增量 API（避开文件面外的编译波及）、高水位去重（跨重连保留、全量重恢复被抑制已文档化）、`DISCONNECT_ERROR` 双形态汇合；Go SDK `-race` 与 TS 168/168 均亲跑） | — |
| PRR-15 | 已验收（2026-12-29；`docs/protocol.md` 重写 835 行 21 节、DOC-1 至 23 全销号、九个文档对齐、防呆断言与事实抽查全过；`AGENTS.md`/`CLAUDE.md` 过时清单与五个代码侧残留点列入完成报告供维护者决定） | — |

**战役完成**（2026-12-27 至 29）：PRR-01 至 PRR-15 全部实施并经主 agent 验收，改动全部留在工作树未提交。遗留小项（均为代码注释或死指标，无行为影响）：`messageloop_presence_publish_failures_total` 指标已无计数点（建议删除）、`errors.proto` 的 `POLICY_DENIED` 注释两用语、`internal/occupancy/defaults.go` 注释残留 `Connected.presence`、`client.go` 一处内部代号注释、`CLAUDE.md` 多处过时（清单见 PRR-15 完成报告）。
