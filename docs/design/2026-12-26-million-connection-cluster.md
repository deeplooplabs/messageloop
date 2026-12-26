# MessageLoop 百万并发连接集群设计

| 字段 | 值 |
| --- | --- |
| 状态 | Accepted（2026-12-26 评审通过，含三项裁决：速率口径、presence 攒批窗口 100 ms、键前缀 `ml2:` → `ml:`）。实施按 §5.1 PR Plan 推进，规格与 prompt 落 `docs/design/tasks/s1m-*` |
| 日期 | 2026-12-26 |
| 基线 | `main` @ `9d7b7fe`。文中行号以该提交为准 |
| 兼容性 | 不要求向后兼容。这是项目在内测阶段的整体立场，不是本设计特有的：服务端与两个 SDK 同版本发布，不支持混合版本集群，不做数据迁移。旧版 SDK 不在支持范围（§3.7） |
| 排期 | §5.2。22 个 PR，约 15.3 人周。1 名熟手独立完成 15 周（M6 在 2027-04-09）；按仓库近期节奏 9 周（M6 在 2027-02-26）。两者另含 1 周缓冲 |
| 关联 | [Session Ownership Reliability](session-ownership-reliability.md) · [Delivery Offset Semantics](delivery-offset-semantics.md) · [Broadcast Batching](2026-10-20-broadcast-batching.md) · [集群开发文档](../developer/04-cluster.md) |
| 评审入口 | 改变现有语义的决策集中在 [§10](#10-评审重点需要确认的语义变化) |

## 1. 问题定义

### 1.1 目标

单个逻辑集群承载 100 万并发连接，并且在节点故障、滚动发布、Redis 抖动时不发生级联过载；同时承载单频道万级订阅的房间——万人聊天室为基线、10 万人游戏房为上限（后者正是攒批设计的原始动机）。

### 1.2 容量包络

本文所有量级估算都基于下面这组假设。它们不是实测值：仓库里没有任何压测数据（[2026-12-04 评审](../review/2026-12-04-comprehensive-review.md) 自述"未做压测 / 故障注入 / 长稳验证"），由 S1M-08 校准。

| 维度 | 假设 |
| --- | --- |
| 连接 | 100 万 ≈ 30–40 节点 × 2.5–3.5 万；单节点按 5 万设计 |
| 投递 | 平均每连接 ≤ 5 msg/s，即集群 ≤ 500 万投递/s，单节点 ≈ 15 万投递/s |
| 发布 | 持久化发布 ≤ 2 万/s 每 Cell（单 Redis 分片优化后的估算上限） |
| 扇出比 | 投递数 / 发布数 ≥ 10 |
| 大频道 | 单频道订阅 1 万–10 万；与上面的投递预算共池 |
| 大频道速率 | 房间订阅数 × 房间消息率 ≤ 集群投递预算：1 万房 ≤ 500 msg/s、10 万房 ≤ 50 msg/s |
| 大频道事件 | join/leave ≤ 50/s 持续（万人涌入 = 60 s 内 1 万次加入） |
| 故障 | 单节点死亡后，受影响会话 resume p99 ≤ 30 s；滚动发布零会话丢失 |
| Redis | 故障转移 ≤ 20 s 时不误判任何节点死亡 |

> 大频道速率口径（房间订阅数 × 消息率 ≤ 集群投递预算：1 万房 ≤ 500 msg/s、10 万房 ≤ 50 msg/s）与 presence 攒批窗口默认 100 ms：均为 2026-12-26 评审裁决；M0 实测显著偏离时再修订。

### 1.3 不可动的语义

以下语义是现有设计刻意建立并已有测试保护的，本设计全部保留：

- 至少一次投递：允许重复，服务端不允许跳过；同频道有序；`Position{stream_epoch, offset}` 语义不变（[delivery-offset-semantics.md](delivery-offset-semantics.md) §3、§6）。
- 会话单活：租约只经 CAS 写入，`session_epoch` 单调且不复用，接管与回滚规则不变（[session-ownership-reliability.md](session-ownership-reliability.md) §2.1）。
- Fenced publish：租约校验、序列号分配、写日志、发布在同一个 Lua 脚本内原子执行，不拆成独立的 GET。
- 3500 / 3502 / 3512 等既有断连码的含义；memory broker 与 Redis broker 的行为等价（KD-K14）。
- Redis 仍是消息骨干：不引入 Kafka / NATS。

### 1.4 成功标准

1. 稳态下没有每连接的 Redis 写。每节点每 30 s 对自己的 owner 集合做一次 `SSCAN`，命令数约为"本地会话数 / 1000"。
2. 3.5 万会话的节点被 kill：受影响会话 100% 恢复，p99 ≤ 30 s，期间不出现 3512 / 3515 级联。
3. 滚动发布：没有任何会话以 3503 结束；单节点排空在 `drain_window` 内完成。
4. Redis 中断 ≤ `node_lease_ttl` 后恢复：零节点被误判死亡。
5. 单 Cell 持久化发布 2 万/s 时发布 p99 ≤ 10 ms。
6. 大频道专项：presence 关闭或开启攒批的 1 万订阅房间在 200 msg/s 下运行，均摊后单节点投递 ≤ 15 万/s；万人涌入（两种 presence 形态各验一遍）不产生级联断开；含 1 万订阅者的节点死亡，回放洪峰在预算内完成，resume p99 仍 ≤ 30 s。

## 2. 现状与问题

### 2.1 百万规模下会先崩的地方

"量级"一列是按 §1.2 的包络做的算术，不是实测。

| # | 现状 | 百万时的量级 | 位置 |
| --- | --- | --- | --- |
| 1 | 修复循环每 30 s 在**每个节点**全量 SCAN 所有会话租约，并逐个 `SADD` 回用户索引 | 35 节点 × 100 万 ≈ 100 万 cmd/s；每节点每轮物化约 100 万个租约对象 | `internal/runtime/cluster_repair.go:269-290` |
| 2 | 每次客户端 ping/pong（SDK 默认 30 s 一次，节流 10 s）触发：租约 GET + CAS 脚本 + 2 条用户索引命令 + 每个 presence 频道 3 条命令 | 每连接 1 频道 ≈ 7 命令 / 30 s → 100 万连接 ≈ 23 万 cmd/s；客户端 ping 调到 10 s 则 70 万。全部是写，落在同一分片 | `internal/session/client.go:1516-1538`、`1923-1956` |
| 3 | 节点租约 TTL 90 s、30 s 续期。节点死亡后每个存活节点再全量 SCAN 一次；租约过期前，resume 走"活主接管"路径，命令等满超时后失败 | 受影响会话最长约 90 s 无法异地恢复；同一时刻 30–40 个节点并发全量 SCAN | `internal/runtime/cluster_state.go:13-14`、`cluster_repair.go:391-436`、`cluster_resume.go:119-150` |
| 4 | 重连退避没有抖动：`delay × factor` 封顶后直接重试，无限次 | 一个节点恢复时，3 万多客户端以同一节奏（1 s 起、×2、30 s 封顶）重连 | `sdks/go/client.go:2374-2377`、`sdks/ts/src/client/client.ts:955-958` |
| 5 | 鉴权：每连接一次 proxy 调用，无缓存，fail-closed，超时 30 s；HTTP 代理使用默认连接池 | 重连风暴直接打满鉴权后端；后端变慢时每个挂起的连接占用 30 s | `internal/session/client.go:359-424`、`internal/proxy/proxy.go:287`、`internal/proxy/http.go:92-96` |
| 6 | SIGTERM 时 `DrainAll(3503)`，SDK 把 3503 视为终态 | 每次发布丢掉一整个节点的会话（SDK 不再自动重连） | `cmd/server/main.go:132-134`、`internal/runtime/node.go:289`、`sdks/go/disconnect.go:47` |
| 7 | 没有节点级连接上限，也没有认证前连接上限 | 单节点可以被压垮；认证前的连接不受任何约束 | `internal/config/config.go:226-229` |
| 8 | 每次发布 3 个 Redis 往返：EVALSHA + `XINFO` + `SET`（best-effort 的 `first_retained` 标记，但同步执行） | 单分片有效发布吞吐被压到估算 1–2 万/s | `pkg/redisbroker/redis.go:557-594` |
| 9 | Redis Cluster 模式是单 Slot 兼容：所有 key 共用 `{messageloop}` | 发布吞吐没有横向扩展路径 | 仓库根 `README.md:124-125`、`pkg/redisbroker/options.go:20-31` |
| 10 | 每节点 1 条 pub/sub 连接、1 个消费者循环（含 JSON 解码）、go-redis 缓冲 1024，满了静默丢 | 单节点入站消息有吞吐上限；突发时丢消息，只靠 seq gap 的 GapNotice 暴露 | `pkg/redisbroker/pubsub.go:17-32`、`465-547` |
| 11 | 每条发布先为攒批阈值检查做一次 O(S) 的合并建表（`NumMatchingSubscribers`）；扇出时每个订阅者阻塞等待写确认，64 并发一波 | 3 万订阅的频道每条消息约 470 波，每波被最慢的写入拖住，最长 10 s | `internal/session/hub.go:774-796`、`596-618`、`internal/runtime/broadcast_batcher.go:82`、`internal/session/session.go:813-818` |
| 12 | Hub 的会话索引是一把全局锁 | 风暴时全节点的连接与断开在一把锁上串行 | `internal/session/hub.go:64-66`、`351-366`、`899-903` |
| 13 | idle 检测周期等于 `idle_timeout`，实际检测窗口是 1–2 倍（默认 300–600 s） | 半开连接最长滞留 10 分钟，期间 presence 显示在线 | `internal/session/heartbeat.go:98-104`、`154-161` |
| 14 | 订阅 saga 在连接的读循环上同步做 5–7 个 Redis 往返（约 10 条命令） | resume 风暴时每个会话的每个频道都要走一遍 | `internal/runtime/node.go:503-596`、`pkg/redisbroker/presence_redis.go:94-105` |
| 15 | 集群命令每条独占一条 Redis SUBSCRIBE 连接；接管命令超时 5 s；收件箱 `MAXLEN` 10000 | 接管风暴时 Redis 连接数暴涨；Evict 可能被裁剪 | `pkg/redisbroker/cluster_command_bus.go:54-100`、`499-506` |
| 16 | occupancy 去重表 `lastApplied` 从不清理 | 内存随（频道 × 曾经加入过的会话）增长 | `internal/runtime/node.go:1609-1626` |
| 17 | 每条入站消息分配 `WithCancelCause` + `AfterFunc` + `WithValue` | 每条消息 5–6 次分配的固定 GC 税 | `internal/session/operation.go:56-96` |
| 18 | 按 user 的操作对每个会话单独 GET 一次租约 | N+1 往返 | `internal/runtime/cluster_user_index.go:32-42` |
| 19 | presence join/leave 每事件对频道全部订阅者各发一帧（transient，独立扇出路径、不进攒批），每事件 `INCR` + `PUBLISH`；扇出走与消息相同的阻塞波次（64 并发 + 10 s 预算） | presence 开启的 1 万房 50 join/s = 50 万帧/s 集群投递；万人涌入风暴 ≈ 10⁸ 帧总量 | `internal/runtime/node.go:1597-1629`、`1689-1716`、`pkg/redisbroker/presence_redis.go:62-71` |
| 20 | resume 回放每请求上限 1000 条（`MaxRecoveredPublications`），无节点级回放预算 | 含 1 万房间订阅者的节点死亡 → 最多 1000 万条首屏回放同时发生 | `internal/runtime/defaults.go:17`、`internal/runtime/recover.go:188-331` |

### 2.2 根因归纳

1. **会话状态按"每连接一份、周期续期"建模**：稳态负载正比于连接数（#2）。
2. **修复与清理用全量 SCAN**：负载正比于节点数 × 连接数（#1、#3）。
3. **故障路径没有"风暴"假设**：无抖动、无准入、无排空协议、检测慢（#3–#7、#15）。
4. **热路径上的同步等待与 O(S) 工作**（#8、#10、#11、#12、#14、#17）。

### 2.3 不构成瓶颈、保持不动的部分

- 每连接成本：WebSocket 3 个 goroutine（读循环、`writerLoop`、`heartbeatLoop`，`internal/session/session.go:335`、`internal/session/heartbeat.go:85`），估算 14–20 KB/连接，5 万连接约 0.7–1 GB。
- 订阅存储：64 个订阅分片 + 16384 把频道锁。
- 兴趣路由：节点只 SUBSCRIBE 有本地订阅者的频道（`pkg/redisbroker/pubsub.go:460-464`），没有默认的全量 `PSUBSCRIBE *`。
- 每个订阅者的扇出不产生 Redis 操作。
- 指标标签基数低，没有按频道 / 会话 / 命名空间的标签。

## 3. 目标设计

### 3.1 总览

```
        ┌──────── Cell：命名空间归置，N 个 Cell 线性扩容 ────────┐
客户端 ─▶ 同构接入节点 × 30–40（连接 + 订阅 + 扇出）             │
   LB     控制面  节点租约(TTL 20s) + 节点会话集合 + 无 TTL 会话租约 │
          消息面  发布 1 个 Redis 往返 │ 实时总线 K 条 pub/sub 连接 │
        └──────────────────────┬──────────────────────────────┘
                               ▼
              Redis（单 Slot：消息日志 + 轻量控制面；稳态无每连接写）
```

四类修改加一个扩展轴：

| 类别 | 做什么 | 解决 |
| --- | --- | --- |
| 控制面 | 节点作用域所有权：会话存活派生自节点存活 | #1、#2、#3、#14、#18 |
| 故障与风暴 | 检测 90 s → 20 s；抖动、准入、排空协议、resume 限流 | #3–#7、#15 |
| 消息面与连接面热路径 | 发布 1 个往返、分片 pub/sub、非阻塞扇出、O(1) 阈值 | #8、#10–#14、#16、#17 |
| Cell | 命名空间归置的独立集群 | #9 |

### 3.2 控制面：节点作用域所有权

会话的存活性不再依赖自己的 TTL 租约，而是派生自所属节点 incarnation 的存活。这是本设计的核心：它把稳态 Redis 负载从"正比于连接数"变成"正比于节点数"。

#### 键布局

全部键前缀由 `ml2:` 统一改为 `ml:`（维护者裁决，2026-12-26）：standalone 与 Cluster 的全部命名空间——控制面（下表）、数据面（stream / pubsub / presence）与命令总线。Cluster 模式整体换到 `ml:{messageloop}:` 前缀，全部同 Slot，脚本的原子性不变。旧 `ml2:*` 键带 TTL 自行过期；epoch 键无 TTL，升级窗口的搬迁见 §5.3。下表"键"列为新前缀下的名字：

| 键 | 今天 | 目标 |
| --- | --- | --- |
| `ml:cluster:node:{node}:{inc}` | 节点租约，TTL 90 s，30 s 续期 | TTL `cluster.node_lease_ttl`（默认 20 s），每 TTL/4 续期 |
| `ml:cluster:owner:{node}:{inc}:sessions` | 无 | 新增。SET，成员为 session ID；TTL 24 h，随节点租约续期刷新 |
| `ml:cluster:session:lease:{sid}` | JSON，TTL 600 s（或按心跳推导），每次 ping 续期 | 同一 JSON 去掉 `expires_at`，**无 TTL**；只在注册、接管、订阅变化时写 |
| `ml:cluster:session:snapshot:{sid}` | 整份 JSON，TTL 24 h，每次 ping 重写 | 只在订阅变化时写；TTL = `resume_window` + 60 s |
| `ml:cluster:session:offsets:{sid}` | 无 | 新增。HASH `channel → max_written_offset`；detach 时写，之后每 `offset_flush_interval` 对有变化的会话写一次；TTL 同 snapshot |
| `ml:cluster:session_epoch:{sid}` | 持久计数器，单调 | 不变 |
| 用户索引成员键 + 用户会话集合键（`userMemberKey` / `userSessionsKey`，`pkg/redisbroker/cluster_directory.go:102-110`） | 每会话一个带 TTL 的成员键 + 集合 | 只保留集合，显式 `SADD` / `SREM`；成员键废弃 |
| presence 成员键 + 频道集合（`memberKey` / `indexKey`，`pkg/redisbroker/presence_redis.go:38-46`） | 成员 TTL 60 s，每次 ping 续期 | 成员记录带 `node_id`、`incarnation_id`；无 TTL；显式移除 + 死亡清理 + 读修复 |

`owner:` 前缀刻意避开节点租约的 SCAN 前缀 `ml:cluster:node:`，与命令总线收件箱的处理方式一致。

#### 生命周期

**注册**（新会话完成 Connect，`AddClient`）

脚本 `claimSessionState`：

```
KEYS: 1 lease, 2 snapshot, 3 epoch counter, 4 owner_sessions(self)
ARGV: 1 desired lease JSON, 2 snapshot JSON, 3 snapshot TTL ms
  lease 不存在                                        → INCR epoch，写入 lease（无 PX）与 snapshot，SADD KEYS[4]，返回 {1, epoch}
  lease 属于 (self, self) 且版本等于本地采纳值          → 同 fence 重入：只刷新 snapshot，SADD KEYS[4] 幂等，返回 {1, 版本}
  其余                                                → 返回 {0, 0}，不写任何键
```

同一 pipeline 里跟上用户会话集合的 `SADD`（仅当已认证用户非空）。连接路径从 2 个往返降到 1 个。

**订阅变化**（subscribe / unsubscribe saga 的 `cluster.session` 步）

现有 `compareAndSwapSessionStateScript`（`cluster_directory.go:255-306`）扩展：

```
KEYS: 1 lease, 2 snapshot, 3 epoch, 4 owner_sessions(self), 5 owner_sessions(expected owner)
  所有权转移成功时：SREM KEYS[5] sid，SADD KEYS[4] sid
  lease 的 SET 去掉 PX
  比较谓词、epoch 分配与返回值不变
```

调用方不再先 GET 再 CAS，而是直接用本地已采纳的 `(node, incarnation, lease_version)` 作为 expected。失败时回退到一次 GET：lease 不存在 → 走注册脚本重入；lease 属于别的 incarnation → 按 fenced 处理（3502）。

**刷新**

删除 `throttledClusterRefresh`（`client.go:1516-1538`）和 `refreshPresence`（`client.go:1923-1956`）。ping/pong 只更新 `lastActivity`。fenced 的发现改由三个途径承担：Evict 命令（至少一次投递）、每一次共享状态写入点的 CAS / fenced publish 校验、本节后面的"节点自审"。

**接管**（`resumeRemoteSession`）

流程不变：GET lease → GET snapshot → CAS（版本 +1）→ takeover 命令 → 既有的回滚与 UNKNOWN 规则、死主绕过规则全部保留。唯一变化是 CAS 脚本顺带把会话从旧 owner 集合挪到新 owner 集合。

**注销**（Close：客户端关闭帧、3511、3512、Server API 断开、detached 超过 `resume_window`）

新增脚本 `releaseSessionState`，取代今天的 GET + Lua + 若干 DEL / SREM：

```
KEYS: 1 lease, 2 snapshot, 3 offsets, 4 owner_sessions(owner), 5 user_sessions
ARGV: 1 node_id, 2 incarnation_id, 3 session_id
  lease 不存在，或 lease 属于 (ARGV[1], ARGV[2])   → DEL 1/2/3，SREM KEYS[4]、KEYS[5]，返回 1
  其余                                            → 返回 0，不动任何键
```

会话没有已认证用户时，KEYS[5] 传 KEYS[4]（`SREM` 幂等，且该成员本来就要移除）。owner-exact 比较沿用 `deleteSessionLeaseIfOwnerScript`（`cluster_directory.go:397-446`）的语义：并发接管刚改写的新租约永远不会被删。一个往返完成。

**detached 保留期**

今天是隐式的，由会话租约 TTL 公式决定（`node.go:953-969`：`max(30s, 2×idle, 3×ping, idle+20s)`）。那个公式存在的原因是租约靠 ping 续期，必须比 idle 超时活得更久；租约不再有 TTL 之后这层耦合消失。改为显式配置 `cluster.resume_window`，默认 `10m`，与心跳配置无关，由所属节点的会话心跳循环计时，到期执行注销脚本。`sessionLeaseTTL()` 删除。

#### 节点死亡清理：三段式

今天的 `onLeave` 在检测到节点离开时立刻删除它的全部会话租约，并且每个节点各做一遍。新模型分三段，由**单个执行者**完成：

状态记录 `ml:cluster:cleanup:{node}:{inc}`（HASH：`detected_at`、`phase`）；执行权 `…:lock`，`SET NX PX 300000`。

| 时间 | 动作 |
| --- | --- |
| T0：确认死亡（节点租约消失 + 直接 GET 复核 + 稳定窗口规则满足） | 写入 cleanup 记录。此时不做任何删除：死主会话已经可以被 resume 接管（既有的死主绕过规则） |
| T0 + `presence_grace`（默认 60 s） | 遍历 owner 集合（`SSCAN` 1000 / 批）→ `MGET` 租约 → 仍属于该 incarnation 的会话：按 snapshot 的订阅逐频道移除 presence，并发合成 leave（限速 `leave_rate`，默认 2000 / s） |
| T0 + `resume_window` | 仍属于该 incarnation 的会话：批量执行 `releaseSessionState`（pipeline 100）；最后删除 owner 集合与 cleanup 记录 |

- **幂等**：所有步骤都是 owner-exact。执行者中途死亡，锁过期后由下一个成员从记录的 phase 继续。
- **presence 宽限**：60 s 内在别处恢复的会话不会产生"离开"事件，与今天"成员 TTL 60 s 内恢复则不产生 ghost leave"的行为一致。
- **恢复窗口的变化**：今天节点死亡后约 90–95 s 租约被删，之后 `resumed=false`；新模型 20 s 起可接管，20 s + `resume_window` 内都能完整恢复。这是语义变化，见 §10。

#### 节点自审

取代 `repairUserIndex` 的全量 SCAN。每个节点每 `cluster.reconcile_interval`（默认 30 s）`SSCAN` **自己的** owner 集合，与 Hub 对账：

| Redis owner 集合 | 本地 Hub | 处理 |
| --- | --- | --- |
| 有 | 无 | 孤儿：执行 `releaseSessionState` |
| 无 | 有，且注册超过 30 s | GET lease：不存在 → 重新注册；属于别的 incarnation → 本地 fence（3502，等价于今天的 `disconnectFenced`） |
| 无 | 有，注册不到 30 s | 跳过（注册竞态） |

自审同时是丢失 Evict 的兜底：收件箱 `MAXLEN` 10000 在大规模接管时可能裁剪掉 Evict，本地残留的旧 attachment 最迟 30 s 后被发现。今天的等价上界是"下一次客户端 ping"（30 s），且只对仍在 ping 的 attachment 成立。保留现有的 projection 重发布与死 projection 回收（各自只与本地频道数、节点数成正比）。

#### Presence

- **Add**（订阅、恢复时）：`SET` 成员（无 TTL，带 `node_id` / `incarnation_id`）+ `SADD` 频道集合，不再续期。
- **Remove**：沿用 `presenceRemoveScript`。
- **读**（`Get`、`PresenceSnapshot`）：过滤 owner incarnation 不在存活视图内的成员，并做读修复（移除 + 合成 leave）。
- 存活视图 = 成员扫描维护的存活 incarnation 集合，加上结论性操作前的直接 GET 复核（与 `confirmDeparture` 相同的模式）。
- 成员 TTL 蒸发触发 ghost leave 的机制（`onSyntheticLeave` 的 TTL 路径）退役，由 owner 存活过滤取代。

#### 用户索引

`AddUserSession` 只做 `SADD`；`RemoveUserSession` 只做 `SREM`。`ExpandUserSessions` 把逐个 GET 改为 pipeline `MGET`，再按 owner 存活过滤。

#### 快照与偏移

快照只在订阅变化时写。Max Written 偏移写到独立的 `offsets` HASH：

- detach 时（连接断开进入 detached 状态）写一次；
- 之后每 `cluster.offset_flush_interval`（默认 60 s，0 关闭）对有变化的会话 pipeline `HSET` 一次。

#### resume 检查点

替换 `recoveryCursor` 的 resume 分支（`internal/runtime/recover.go:352-364`）。按频道：

```
fresh                              → 从头（不变）
snapshot.BrokerEpoch ≠ 当前 epoch  → epoch reset（不变）
S = snapshot.ChannelOffsets[ch]     （订阅变化时的值，可能缺失）
H = offsets[ch]                     （detach / 刷盘时的值，可能缺失）
C = 客户端 cursor.offset            （可能缺失；cursor.epoch 非空且 ≠ 当前 → epoch reset，不变）
checkpoint = max(S, H, C 中存在者)
S、H、C 都缺失                       → skip
```

- 快照仍是下限：客户端游标比快照旧时，结果与今天完全一致。
- 客户端游标比快照新时不再重复回放，这样就不需要按 ping 持久化偏移。
- 不对游标设上限校验：客户端声称的游标只影响它自己，与 `fresh=true` 同属客户端自担的跳过。
- 快照没有偏移时今天一律 skip（`recover.go:359-363`），新规则在客户端带游标时会回放。这是语义变化，见 §10。

#### 每连接 Redis 成本：今天与目标

| 事件 | 今天 | 目标 |
| --- | --- | --- |
| 连接（注册） | GET + CAS + 成员 SET + `SADD`，2 个往返 | claim 脚本 + `SADD`，1 个往返 |
| 客户端 ping/pong | 4 条命令 + 每个 presence 频道 3 条 | 0 |
| 订阅（非首个本地订阅者） | 约 9–10 条命令，5–6 个往返 | CAS + presence + occupancy，3 个往返；projection 进批量 |
| 发布（持久化） | 3 个往返 | 1 个往返 |
| 断开（显式关闭） | GET + Lua + DEL / `SREM` | release 脚本，1 个往返 |
| 节点死亡（每个死会话） | 每个存活节点各 SCAN 全量并逐个处理 | 单执行者：批量 `MGET` + release + presence 清理，各一次 |
| 稳态周期 | 每节点每 30 s SCAN 全量租约 | 每节点每 30 s `SSCAN` 自己的集合（正比于本地会话数） |

### 3.3 故障检测与风暴控制

**检测**

- `cluster.node_lease_ttl` 默认 20 s，续期间隔 TTL/4；成员扫描间隔 `cluster.membership_interval` 默认 2 s。
- 稳定窗口规则：每个节点记录最近一次 Redis 操作错误时间 `lastRedisErrorAt`（网络 / 超时错误，`redis.Nil` 不算）。只有 `now − lastRedisErrorAt ≥ node_lease_ttl` 时才允许触发节点离开清理。否则一次超过 TTL 的 Redis 故障转移会被当成全体死亡。

**resume**

- 死主接管失败时快速失败，不再每次挂满 5 s：返回 `Redirect{reason=SERVER_BUSY, retry_after_ms}` 并以 3515 关闭。`retry_after` 的取值：旧主节点租约剩余时间小于 TTL/2（已漏续期）时为"剩余时间 + 1 s"，否则 2 s。
- takeover 命令超时 `cluster.takeover_timeout` 默认 2 s。
- 每节点 resume 并发上限 `cluster.max_concurrent_resumes` 默认 2000，覆盖从读取租约到恢复订阅完成的全过程；超出的连接收到 `Redirect{SERVER_BUSY}` + 3515，`retry_after` 取 1–5 s 的随机值。
- 历史回放速率预算 `cluster.resume_replay_rate` 默认 5 万条 / s，所有回放共享；拿不到预算的回放在自己的并发名额内等待。`MaxRecoveredPublications`（1000）的单请求上限不变。

**命令总线应答**

每个发送节点一条长连接，订阅 `…cmd:reply:{sender_incarnation}`；应答消息携带 `command_id`，发送端用一个接收 goroutine 按 `command_id` 分发。连接断开时在途命令按 UNKNOWN 处理，与今天的传输失败语义一致。收件箱 `MAXLEN` 保持 10000，被裁剪的 Evict 由节点自审兜底。

**准入控制**

| 配置 | 默认 | 作用域 |
| --- | --- | --- |
| `server.limits.max_connections` | 0（不限） | 每节点已认证连接总数 |
| `server.limits.max_pending_connections` | 5000 | 每节点已完成握手、尚未收到 Connected 的连接 |
| `server.limits.max_connects_per_second` | 1000 | 每节点新连接的令牌桶 |

超限处理：握手完成后发 `Redirect{SERVER_BUSY, retry_after_ms = 1–5 s 随机}`，再以 3515 关闭。

**排空**

SIGTERM 固定走排空，没有第二种模式。顺序：

1. readiness 置 0，关闭监听，停止接受新连接。
2. 对全部会话发 `Redirect{DRAIN, retry_after_ms = [0, drain_window) 内均匀随机}`，随即以 3516 关闭。重连的错峰由客户端的 `retry_after` 完成，服务端不再自己错峰。
3. 等待 `server.shutdown.drain_window`（默认 10 s）+ 5 s 让连接关闭，然后兜底 `DrainAll(3516)`。
4. 进入既有的集群关闭流程。

`drain_window + 10 s` 必须不超过进程的关闭预算（今天是 30 s，`cmd/server/main.go:165`），由配置校验保证。3503 只保留给 Server API 的显式强制断开。

**SDK（Go 与 TS 同步）**

- 退避改为全抖动：`delay = random(0, min(max, initial × factor^n))`。
- 收到 `Redirect`：`delay = max(delay, retry_after_ms)`；`endpoint` 非空且 scheme 与当前连接相同时，本次重连改拨该地址，成功后恢复原始地址。新增选项 `allowRedirect`，默认 `true`。
- 3515、3516 都不是终态。
- 前提是自动重连开启：Go SDK `AutoReconnect` 默认 `false`（TS 默认 `true`）。抖动、`retry_after`、Redirect 只对开启自动重连的客户端生效；部署文档写明这一点（S1M-20）。

**鉴权路径**

- `proxy[].auth_timeout` 默认 5 s，只作用于 `$authenticate`；RPC 超时仍是 30 s。
- HTTP 代理连接池：`MaxIdleConnsPerHost` 100、`MaxIdleConns` 256、`IdleConnTimeout` 90 s。
- `proxy[].auth_cache_ttl` 默认 0（关闭），上限 60 s。只缓存成功结果，键为 `sha256(token)`，不缓存 token 字段；single-flight；LRU 上限 10 万条。失败永不缓存，fail-closed 不变。

### 3.4 消息面

**发布**

删除 `updateFirstRetained` 与 `ml2:stream:retained:{ch}` 标记键。`History` 已经在标记缺失时回退到首批第一条（`pkg/redisbroker/history.go:83-85`），语义不变。每次发布从 3 个往返降到 1 个。fenced publish 脚本不变。

**实时总线**

- `broker.redis.live_connections` 默认 4，范围 1–64。频道按 `fnv1a(channel) % K` 固定到一条连接，通配 pattern 按 `fnv1a(pattern) % K` 固定——重连前后订阅不漂移；一条频道只经过一条连接、一个 delivery worker（16 个、按频道哈希），同频道有序契约不变。**跨连接的重复投递是存在的，且去重机制已有**：Redis 按订阅逐个投递，一个 exact 订阅与一个命中的 pattern 分属两条连接时会各收一次——与今天单连接上 exact+pattern 同时命中的重复同构，语义不变。持久化消息由 `deliverOnce` 的 `deliverMu` + `lastOffsets` 串行去重（broker 全局锁，跨连接同样成立）；occupancy 事件由 gen（`lastApplied`）去重；`PublishTransient` 的同型双投是既有行为，不因分片引入。
- 每条连接有自己的兴趣子集、自己的 `runPubSub` 循环、自己的 catch-up（只覆盖自己的频道）。
- 投递 worker 池不变（16 个，按频道哈希）：一个频道只经过一条连接、一个 worker，同频道有序契约不变。
- 用阻塞的 `Receive()` 循环替换带 1024 缓冲的 channel，不再静默丢。消费停滞时背压落到 Redis 连接，由 `client-output-buffer-limit pubsub`（要求配置，建议 `256mb 64mb 60`）兜底。启动时用 `CONFIG GET` 读取该值，为 0 则告警；CONFIG 被禁用时跳过。

**扇出**

- `BroadcastPublications` 改为非阻塞：遍历订阅者直接入队，队列满即 `Close(3512)`（现有策略），不再等待写确认，去掉 64 并发的波次与 `broadcastWriteBudget`。
- Max Written 的回填移到 writer：`queuedFrame` 携带 `(channel, maxOffset)`，`Transport.Write` 返回 nil 后调用 `Hub.MergeMaxWrittenOffset`——[delivery-offset-semantics.md](delivery-offset-semantics.md) §7.2 已经规划了这个入口。detach 时仍在队列里的帧不回填，与今天的语义一致。
- 需要写结果的路径（PublishAck、RPC reply、recover 回放）继续使用阻塞的 `Send`。
- GapNotice 与 presence 事件的扇出走同一个非阻塞入口。

**其他**

- 攒批阈值检查：Hub 没有任何通配订阅时用 `NumSubscribers`（O(1)），有通配订阅时保持 `NumMatchingSubscribers`。
- 攒批投递默认开启（今天默认关闭），`server.broadcast.enabled: false` 关闭。
- `lastApplied` 挪到会话级：per-Session 的 `channel → gen` 小 map，随订阅移除与 `Close` 清理。修正原表述（"挪到 `Subscriber` 条目上"）：wildcard 订阅者没有 per-channel 的 Subscriber 条目，只有会话级状态能同时覆盖 exact 与 wildcard 接收者。边界（S1M-03 落地钉住）：事件主体不在本节点时没有会话状态可去重——按 gen 直接投递（客户端按 gen 去重），节点级 exact+pattern 双投递在该场景可能重复送达 join/leave，属可容忍的 at-least-once（快照自愈）；更精细的 per-channel gen 水位线记为 S1M-16 的可选精化。
- projection 的逐订阅调整改为节点内的脏集合，每 1 s pipeline 刷新一次；`GetChannels` 的计数最多滞后 1 s。
- **presence 攒批（可选，默认关）**：同一频道窗口内的 join/leave 事件合成一个 `presence_batch` 帧投给每个订阅者；事件本身仍是逐条 transient（gen、快照自愈语义不变），只是合帧。机制镜像攒批投递的四件套：每频道 accumulator + flusher、双上限缓冲（`max_events` 64 / `max_batch_bytes` 16 KiB）、满则阻塞 flusher 上游沿 broker 既有反压链传回（transient 无追平，丢失靠下一条事件或快照自愈——与现有 occupancy 丢失语义一致）、闲置回收 30 s、Close 幂等 + 扫尾 flush；同频道事件按 gen 序进批，"本人不收自己的 join/leave"逐收件者过滤——批内不含本人事件的订阅者共享按 wire 编码序列化一次的帧，含本人事件的少数订阅者单独重编。全局开关 `server.presence_batching`（nil = 关）：`max_delay` 默认 100 ms（校验 (0, 1s]；每订阅者帧率 ≤ 窗口倒数 = 10 帧/s）、`max_events` 64、`max_batch_bytes` 16 KiB（2× ≤ `max_message_size`）。GapNotice 不攒批（稀有、且是信号帧）。
- `broker.redis.pool_size` 默认 10 → 32。

#### 大频道专项（单频道 1 万–10 万订阅）

万人聊天室（1 万）与 10 万人游戏房（10 万，攒批设计的原始动机）不需要新架构，但需要四条专项算术与一套治理。机制都在本设计或既有代码里，本节补上算术与治理结论。

**消息扇出**。攒批窗口 `max_delay`（默认 8 ms）决定每订阅者帧率 ≈ `min(125 帧/s, 房间消息率)`——窗口攒到就发，200 msg/s 的房间每订阅者约 125 帧/s、批内约 1.6 条。单节点投递 = 本地订阅者 × 该帧率：30 节点均摊的 1 万房（本地约 333）≈ 4.2 万帧/s，在 15 万/s 的单节点预算内。总量约束是 **房间订阅数 × 房间消息率 ≤ 集群投递预算（500 万/s，与 §1.2 的投递行共池）**：1 万房 ≤ 500 msg/s、10 万房 ≤ 50 msg/s。健康订阅者的数据 lane 缓冲 256 帧 × ≤32 条/帧 ≈ 8000 条消息——房间要持续积压 8000+ 条才会踢到它（被踢者按既有语义 3512，重连恢复）。房间均摊后本地订阅 < 256 时自动不攒批（阈值按本地订阅数），小房间路径不受影响。

**presence 是大频道的第一压力源，不是消息**。join/leave 是 transient，默认逐事件经 `fanOutToRecipients` 扇出（每订阅者每事件一帧；§3.4 已把该入口并入非阻塞路径），每事件 `INCR` + `PUBLISH`（`node.go:1597-1629`、`1689-1716`）。presence 开启、未攒批的 1 万房 50 join/s = 50 万帧/s 集群投递（投递预算的 1/10）；万人涌入（60 s 内 1 万次加入）≈ 167/s × 1 万 ≈ 10⁸ 帧总量、投递预算的 1/3。治理按产品语义二选一，都走 policy：**`presence: false`**——进入/离开不进产品语义时最省，join 零扇出，只剩订阅变化的注册 CAS 与 projection 批量刷新；或 **`presence: true` + `presence_batching: true`**——要实时进入提示时开攒批（§3.4 "presence 攒批"），每订阅者帧率从事件率压到窗口倒数（默认 100 ms → ≤10 帧/s），万人涌入从每订阅者约 10⁴ 帧降到约 600 帧；单节点帧率 = 本地订阅者 ÷ 窗口——默认窗口下 1 万订阅集中 = 10 万帧/s（预算内），10 万订阅集中 = 100 万帧/s（超预算：按同一公式另选窗口 ≥ 700 ms，或靠 LB 均摊——容量规划项）。代价是显示延迟 = 窗口时长。两种形态下 join/leave 率都计入容量规划。

**resume 回放洪峰**。死节点上的房间订阅者全部 resume，每个首屏回放 ≤ `min(history_size, MaxRecoveredPublications = 1000)`（`defaults.go:17`）。默认 history 1000 时，1 万订阅集中在一个节点 = 1000 万条首屏同时回放，5 万/s 的回放预算要 200 s。缓解三层叠加：channel policy 按房间规模收紧 `history_size`（万级 128–256——聊天室历史本就只值最近几屏；10 万级 ≤ 64）；LB 均摊后单节点只承担房间份额 × `history_size`（333 × 128 ≈ 4.3 万条 → <1 s）；首屏之后由客户端按需分页拉取（B4 恢复调度）。

**治理走 channel policy，不加自适应代码**。survey 默认闸门 `max_survey_subscribers: 256` 拒绝万级频道（显式放开自担 O(S log S) + 每订阅者一个 goroutine）；presence 快照 cap `presence_snapshot_limit: 256`；攒批可按频道 `batching: true/false` 覆盖。万级频道的全部订阅增删落在该频道哈希到的单一 subShard 锁上——µs 级 map 操作，10 万 join 的风暴总锁占用约 50 ms，无碍。阈值检查在有通配符命中该频道时退回 O(S) 合并，与扇出同阶，可接受。部署样例（S1M-20 落进文档）：

```yaml
server.authorizer.rules:
  - pattern: "room.big.*"     # 万级订阅房间
    history_size: 128          # 回放洪峰：死节点首屏 ≤128 条/订阅者；10 万级房间收到 ≤64
    presence: false            # 形态一：进入/离开不进产品语义（最省）
    # 形态二：要实时进入提示——逐帧扇出改为开攒批
    # presence: true
    # presence_batching: true  # 100ms 窗口 → 每订阅者 ≤10 帧/s
```

### 3.5 连接面

- **Hub 会话索引分片**：`sessions` 按 `fnv1a(sessionID)` 分 64 片，各带独立 `RWMutex`。锁顺序固定为"会话索引片 → connShard"：`Add` / `RemoveSessionIfMatches` 在两把锁内完成注册与索引，`LookupSession` 只拿索引片的读锁，因此索引命中的会话一定是注册完成的，与今天全局锁下的可见性一致。
- **idle 检测周期**：`idle_timeout / 4`，检测窗口从 1–2 倍收到 ≤ 1.25 倍。默认 `idle_timeout` 不变，部署文档对大规模部署建议 90–120 s。
- **入站操作的 context**：只有 RPC 与异步操作派生子 context；同步短操作直接使用会话的 `opCtx`，不再每条消息分配 `WithCancelCause` + `AfterFunc` + `WithValue`。
- **`DrainAll`**：256 个 worker 的有界池，取代每会话一个 goroutine。
- **启动预检**：读取 `RLIMIT_NOFILE`。配置了 `max_connections` 且软限制低于 `max_connections + 1024` 时先把软限制提到硬限制，仍不足则拒绝启动。始终打印生效的限制与 `GOMEMLIMIT` 提示。

### 3.6 Cell：水平扩展轴

一个 Cell 是一个独立的 MessageLoop 集群，有自己的 Redis。一个命名空间只归一个 Cell，数据面零语义变化。优化后单个 Cell 的上限是 Redis 分片的发布吞吐与故障爆炸半径；100 万连接约 3–4 个 Cell。

**路由**

- 连接：鉴权解析出命名空间后，若它不属于本 Cell，按 `cluster.cells` 找到归属 Cell，发 `Redirect{WRONG_CELL, endpoint = 该 Cell 对应传输的地址}`，以 3516 关闭。没有条目匹配时沿用现有的命名空间拒绝路径。
- resume：客户端在 `Connect.cell_id` 里回带被恢复会话的 `Connected.cell_id`（全新连接不带）。它与本 Cell 不同且 `cluster.cells` 中有对应条目时，Redirect 到该 Cell；否则走正常的 resume 流程。
- 边缘按租户预路由只是优化，让握手一次到位；带内 Redirect 才是唯一的事实来源，因为命名空间只在握手之后的 Connect 帧里才可知。
- Server API 不变，调用方指向目标 Cell。
- proxy 后端与 registry 随 Cell 隔离：`registry.redis` 继承各 Cell 自己的 broker Redis。一个后端服务要服务多个 Cell 时，在每个 Cell 各注册一份。

**不变量**：一个命名空间恰好属于一个 Cell。配置校验拒绝 `cluster.cells` 内跨 `cell_id` 的命名空间 glob 重叠；跨进程的一致性无法校验，本 Cell 的 `cell_id` 不在任一条目中时启动告警。

### 3.7 协议与配置变更清单

**协议（不做兼容协商）**

| 变更 | 内容 |
| --- | --- |
| `Connect.cell_id = 8` | string |
| `Connected.cell_id = 6` | string |
| `OutboundMessage.redirect = 20` | `Redirect { string endpoint = 1; uint32 retry_after_ms = 2; RedirectReason reason = 3; }` |
| `RedirectReason` | `UNSPECIFIED = 0; DRAIN = 1; WRONG_CELL = 2; SERVER_BUSY = 3` |
| `OutboundMessage.presence_batch = 21` | `PresenceBatch { repeated PresenceEvent events = 1; }`；批内按事件 gen 序；SDK 拆开逐事件走既有回调，应用层无感 |
| 断连码 3515 | `ServerBusy`，可重连，必须遵循 `retry_after_ms` |
| 断连码 3516 | `ServerDraining`，可重连，必须遵循 `retry_after_ms` |

- 不引入 `caps` 协商：服务端在所有需要 `retry_after` 的路径上都直接发 `Redirect`，客户端必须实现它（抖动、`retry_after`、重定向）。
- 协议代际保持 2：帧格式没有变化，新增的只有字段、信封与断连码，`proto` 包名里的 `v2` 与代际一致。升代际是更硬的切割（旧 SDK 直接收到 3514），本设计不需要。
- 旧版 SDK 连到新服务端不受支持。具体表现：排空与 Cell 重定向时收不到有效指引，会按旧退避立即重连。
- `Redirect` 与断连码的发送次序固定：先发 `Redirect` 信封，随后是携带断连码的 `Error` 信封与传输关闭；SDK 两帧都处理——`Redirect` 提供参数，`Error` 提供码。
- 断连码同步四处：`internal/wire/disconnect.go`、`protocol` 包、`docs/protocol.md` 的 Disconnect Codes 表、SDK 的码表。

**配置**

| 键 | 默认 | 说明 |
| --- | --- | --- |
| `cluster.node_lease_ttl` | `20s` | 节点租约 TTL，续期间隔为其 1/4 |
| `cluster.membership_interval` | `2s` | 成员扫描间隔 |
| `cluster.reconcile_interval` | `30s` | 节点自审间隔 |
| `cluster.resume_window` | `10m` | detached 保留期，也是死亡清理的最终删除时间；与心跳配置无关 |
| `cluster.offset_flush_interval` | `60s` | 0 关闭 |
| `cluster.cleanup.presence_grace` | `60s` | 死亡清理第一段的等待 |
| `cluster.cleanup.leave_rate` | `2000` | 合成 leave 的限速（/ s） |
| `cluster.takeover_timeout` | `2s` | takeover 命令超时 |
| `cluster.max_concurrent_resumes` | `2000` | 每节点 resume 并发 |
| `cluster.resume_replay_rate` | `50000` | 每节点回放速率（条 / s） |
| `cluster.cell_id` | `default` | 本 Cell 标识 |
| `cluster.cells` | `[]` | `[{cell_id, namespaces: [glob], endpoints: {websocket, grpc, quic, kcp}}]` |
| `server.limits.max_connections` | `0` | 每节点已认证连接上限 |
| `server.limits.max_pending_connections` | `5000` | 认证前连接上限 |
| `server.limits.max_connects_per_second` | `1000` | 新连接速率 |
| `server.shutdown.drain_window` | `10s` | `retry_after` 的取值范围，也是等待连接关闭的时间；须满足 `drain_window + 10s ≤ 进程关闭预算` |
| `server.broadcast` | 开启 | `enabled: false` 关闭 |
| `server.presence_batching` | nil（关） | `max_delay` 100ms / `max_events` 64 / `max_batch_bytes` 16KiB / `idle_reap` 30s；校验同攒批（`2×max_batch_bytes ≤ max_message_size`）；前缀规则键 `presence_batching`（nil 继承全局） |
| `broker.redis.live_connections` | `4` | 1–64 |
| `broker.redis.pool_size` | `32` | 原为 10；应用于全部五个 Redis 客户端（broker、命令总线、会话目录、查询存储、presence），不只是 broker |
| `proxy[].auth_timeout` | `5s` | 只作用于 `$authenticate` |
| `proxy[].auth_cache_ttl` | `0` | 上限 `60s` |

### 3.8 可观测性

新增指标沿用现有模式（`internal/metrics`，集群启用时统一 `node_id` 单标签），标签全部低基数——不引入按频道 / 会话 / 命名空间的标签：

| 指标 | 类型 | 标签 | 归属 PR |
| --- | --- | --- | --- |
| `connections_rejected_total` | counter | `reason`：node_max / pending_max / rate | S1M-14 |
| `redirects_sent_total` | counter | `reason`：drain / wrong_cell / server_busy | S1M-15、19 |
| `resumes_active`、`resume_rejections_total` | gauge、counter | — | S1M-14 |
| `replay_messages_total`、`replay_throttled_total` | counter | — | S1M-13、14 |
| `presence_batch_events_total`、`presence_batch_flush_seconds` | counter、histogram | `trigger`：window / size / bytes / shutdown（对齐攒批投递的既有指标形态） | S1M-22 |
| `cluster_orphan_sessions`、`cleanup_lag_seconds` | gauge、histogram | — | S1M-11 |
| `livebus_reconnects_total` | counter | `connection`（分片序号） | S1M-16 |
| `auth_cache_hits_total`、`auth_cache_misses_total` | counter | — | S1M-15 |

§7 的 loadgen 断言与压测报告以这些指标为口径。

## 4. 关键决策及理由

| 分叉 | 选择 | 理由与否掉了什么 |
| --- | --- | --- |
| 会话存活放在哪 | 节点作用域所有权 | 否掉"保留 TTL 但批量续期"：负载仍正比于连接数。会话 TTL 的保护作用（活着的静默会话不被抢）由节点存活 + 本地 idle + 节点自审接管。会话不可能活得比它的节点 incarnation 更久 |
| fenced 的发现 | Evict + 写入点校验 + 节点自审 | 否掉保留每 ping 刷新：自审的上界（30 s）与今天持平，并且对僵尸 attachment 同样生效 |
| resume 检查点 | `max(S, H, C)` | 不这样就无法停止按 ping 持久化偏移。SDK 每次重连都带游标；客户端本来就能用 `fresh` 跳过，信任游标不引入新能力；快照仍是下限 |
| 死亡后的清理 | 单执行者、三段式 | 今天每个节点各删一遍，且检测到即删，恢复窗口只有约 90 s。owner 集合让清理规模只与死节点的会话数有关 |
| 死亡判定权威 | Redis 节点租约，TTL 20 s | 否掉 gossip 成员管理（多一个子系统）与直接探测（分区时结论不可靠）。代价是死节点会话最长 20 s 不能异地恢复，今天是 90 s |
| Redis 抖动 | 稳定窗口规则 | TTL 从 90 s 降到 20 s 后，一次慢故障转移更容易被误读为全体死亡 |
| 实时投递载体 | 分片的多条 pub/sub 连接 | Redis PUBLISH 的成本是 O(有兴趣的节点数)，相对 XADD + Lua 很小；真正的上限在节点端的单消费者循环。否掉节点间 mesh：新的子系统、新的故障模式 |
| 消息面横向扩展 | Cell | 否掉按频道 hash tag 分 Slot：会话与频道是多对多，租约无法与任意频道同 Slot，拆开租约校验会把单活从"原子"弱化成约一个往返的僵尸窗口。否掉 edge/core 拆分：要重做定序、history、epoch 机制 |
| 扇出同步模型 | 非阻塞入队 + writer 回填 | 阻塞的唯一理由是更新 Max Written，writer 自己能做 |
| 排空语义 | Redirect + 3516 | 今天的 3503 让每次发布都丢会话 |
| 心跳调度 | 保留每连接 goroutine，只改 tick 周期 | 5 万连接的定时器开销可以忽略；中心时间轮只省栈内存 |
| 攒批默认值 | 开启 | 只影响本地订阅 ≥ 256 的频道，代价是这些频道 +8 ms |
| 鉴权缓存 | 可选，默认关 | 保留 fail-closed 的立场；风暴主要靠准入、抖动、短超时解决 |
| 命名空间到 Cell 的路由 | 带内 Redirect | 否掉只在边缘路由：命名空间在握手之后才可知，单一入口无法工作 |
| 兼容性 | 不做向后兼容 | 项目处于内测阶段，维护者裁决整体不要求向后兼容。因此去掉 caps 协商、legacy 开关、混合版本滚动、双格式租约。代际不升，因为帧格式未变 |
| 大频道的 presence 治理 | 静态 channel policy 二选一：`presence: false` 或 `presence + presence_batching` | join 扇出成本 = 事件率 × 订阅数，是容量规划项：未攒批的 1 万房 50 join/s 就是 50 万帧/s。攒批把帧率从事件率压到窗口倒数（默认 100 ms → 10 帧/s/订阅者），显示延迟 = 窗口时长，由部署侧按产品语义选择。否掉自适应扇出节流（无实测数据支撑阈值——先由 loadgen 万人房间场景给数字） |
| presence 攒批窗口默认 | 100 ms | 维护者裁决（2026-12-26）：进入提示延迟优先于攒批收益；10 万级集中部署的 presence 房间按"本地订阅者 ÷ 窗口 ≤ 15 万帧/s"公式另选窗口（≥ 700 ms） |
| 大频道节点死亡的恢复洪峰 | policy 按房间规模收紧 `history_size` + B4 分页恢复 | 否掉下调服务端回放预算：预算是保护机制不是调度器；首屏回放量由部署侧历史深度决定，LB 均摊把洪峰压到每节点"房间份额 × history_size" |
| 大频道速率口径 | 房间订阅数 × 房间消息率 ≤ 集群投递预算（§1.2） | 维护者裁决接受（2026-12-26）；M0 实测显著偏离时再修订。否掉现在就放宽：没有证据前不动口径 |
| 键前缀 | `ml:` 全命名空间（原 `ml2:`） | 维护者裁决（2026-12-26）：协议代际不进键名。代价：升级 / 回滚窗口各一条 `RENAME`（broker epoch 键）；其余旧键随 TTL 过期；`session_epoch` 计数器是无 TTL 的无害孤儿，事后清理 |

## 5. 实施计划

### 5.1 实现顺序（PR Plan）

每个 PR 可独立合并到 `main` 并自带测试。开工前先产出该 PR 的规格与实现 prompt，沿用 `docs/design/tasks/` 的格式，文件名前缀 `s1m-`。

| PR | 标题 | 依赖 | 人周 | 列车 |
| --- | --- | --- | --- | --- |
| S1M-01 | SDK 重连全抖动（Go、TS） | — | 0.3 | R1 |
| S1M-02 | 发布去掉 `first_retained`，降到 1 个往返 | — | 0.2 | R1 |
| S1M-03 | 用户索引 `MGET`、`lastApplied` 会话级化、HTTP 代理连接池、`auth_timeout` | — | 0.4 | R1 |
| S1M-04 | Hub 会话索引分片、idle tick、入站 context、`DrainAll` 池、启动预检 | — | 0.6 | R1 |
| S1M-05 | 协议先行：`Redirect`、`RedirectReason`、`cell_id` × 2、`PresenceBatch`、断连码 3515 / 3516 | — | 0.3 | R2 |
| S1M-06 | SDK：`Redirect`、`retry_after`、`allowRedirect`、`cell_id` 回带 | 05、01 | 0.6 | R2 |
| S1M-07 | `cmd/loadgen` 与三个基准 | — | 1.0 | 工具 |
| S1M-08 | 基线报告与包络校准 | 07 | 0.3 | — |
| S1M-09 | 目录接口与三个脚本（contracts、sim、noop、Redis 实现）+ 键前缀 `ml2:` → `ml:`（options.go 常量、全命名空间） | — | 1.0 | R2 |
| S1M-10 | 注册 / 订阅 / 注销切换，删除每 ping 刷新，无 TTL 租约，`resume_window` | 09 | 1.2 | R2 |
| S1M-11 | 三段式死亡清理、节点自审、节点租约 TTL 与稳定窗口 | 10 | 1.2 | R2 |
| S1M-12 | presence 显式化、用户索引去成员键 | 11 | 0.8 | R2 |
| S1M-13 | resume 检查点 `max(S, H, C)`、offsets HASH、saga 去前置 GET（含 B1 §7.3） | 10 | 1.0 | R2 |
| S1M-14 | 准入控制、resume 限流与快速失败、takeover 超时 | 05、06、11、13 | 0.8 | R2 |
| S1M-15 | 排空协议、命令总线应答长连接、鉴权缓存 | 05、06 | 0.7 | R2 |
| S1M-16 | 实时总线分片与 `Receive()` 循环、`pool_size` | — | 1.0 | R2 |
| S1M-17 | 非阻塞扇出与 writer 回填（含 B1 §7.2）、O(1) 阈值 | — | 1.2 | R2 |
| S1M-18 | 攒批默认开启、projection 批量刷新 | — | 0.3 | R2 |
| S1M-19 | Cell 配置、WRONG_CELL 与 resume 路由 | 05、06、14 | 0.6 | R2 |
| S1M-20 | 文档：配置、集群、部署、协议、README；万级房间的 policy 推荐块 | 09–19 | 0.4 | R2 |
| S1M-21 | 全部场景压测与长稳 | 全部 | 0.8 | 门禁 |
| S1M-22 | presence 可选攒批：batcher + 两个 SDK 的 `presence_batch` 解析 | 05、17 | 0.6 | R2 |

合计约 **15.3 人周**，另加 1 周缓冲。人周口径与 ROADMAP 一致：1 名熟手的投入。

**发布列车**

- **R1 速赢**：S1M-01–04。不改协议、不改节点之间的协作方式，可以滚动上线。
- **R2 规模化**：S1M-05、06、09–19、22。整体替换集群，服务端与两个 SDK 同版本发布。05、06 先行合入；服务端在 14、15、19 合入之前不发 `Redirect`，所以中间状态对尚未升级的 SDK 没有影响。
- 07、08 是工具与证据；20、21 是收口与门禁。

```mermaid
flowchart LR
  P01[S1M-01 抖动] --> P06[S1M-06 SDK]
  P05[S1M-05 协议] --> P06
  P07[S1M-07 loadgen] --> P08[S1M-08 基线]
  P09[S1M-09 接口与脚本] --> P10[S1M-10 切换]
  P10 --> P11[S1M-11 清理与自审]
  P10 --> P13[S1M-13 检查点]
  P11 --> P12[S1M-12 presence]
  P11 --> P14[S1M-14 准入与限流]
  P13 --> P14
  P06 --> P14
  P06 --> P15[S1M-15 排空与应答]
  P06 --> P19[S1M-19 Cell]
  P14 --> P19
  P16[S1M-16 实时总线]
  P17[S1M-17 扇出]
  P18[S1M-18 攒批]
  P17 --> P22
  P22[S1M-22 presence攒批]
```

S1M-16、18 与其他 PR 没有依赖；S1M-22 依赖 05（协议臂）与 17（非阻塞扇出入口），SDK 部分在 06 合入后进行。但受下面的串行规则约束。

**同文件串行**

| 文件 | 顺序 |
| --- | --- |
| `internal/session/client.go` | 04 → 10 → 14 → 19 |
| `internal/session/hub.go`、`session.go` | 03 → 04 → 17 |
| `internal/runtime/node.go` | 03 → 10 → 11 → 12 → 18 → 22 |
| `internal/runtime/cluster_resume.go` | 10 → 13 → 14 |
| `internal/runtime/recover.go` | 13 |
| `sdks/go/client.go`、`sdks/ts/src/client/*` | 01 → 06 → 22 |
| `internal/config/config.go` | 每个 PR 都会加键，冲突面小，顺序不限 |

**与在途工作的关系**

| 在途工作 | 关系 |
| --- | --- |
| [B1 Delivery Offset Semantics](delivery-offset-semantics.md)（设计评审稿） | B1 §7.2 的 `MergeMaxWrittenOffset` 由 S1M-17 落地，§7.3 的 recovery 三值区分由 S1M-13 落地。两处都是本设计必须改到的同一段代码，分开做要改两遍。B1 的其余部分（§7.1 术语、§8 测试矩阵）随之收口 |
| [Phase B Session Ownership](session-ownership-reliability.md)（Stage 1，待评审） | §9（Broadcast 与 Transport 写同步）被 S1M-17 取代；§12（数据迁移与历史 Lease 兼容）因不要求向后兼容而作废；§5（Takeover UNKNOWN 协调）与 §6（Operation Lifetime）不在本计划内，但分别与 S1M-14、S1M-04 在 `cluster_resume.go`、`operation.go` 上冲突。本计划先合入，Phase B 开工时在其之上 rebase |
| [2026-12-04 评审](../review/2026-12-04-comprehensive-review.md)遗留的 P1-12（连接数上限） | 由 S1M-14 关闭 |
| ROADMAP 的版本表 | 最新 tag 是 `v1.4.0-rc.3`，ROADMAP 的里程碑表仍停在 v1.1。本计划不绑定版本号，统一称 Scale-1M |

### 5.2 排期

基准日 2026-12-26（周六），W1 从 2026-12-28 起算。日历没有扣除法定假期，由缓冲吸收。

日历给两种口径。参考依据：v1.0 的 14 人周计划由实现 agent 在 2 天内做完（2026-08-13 制定、08-15 全部实现），但从实现完成到发版门禁复核用了两个月（08-15 到 10-15），时间主要花在评审与修复循环。本计划按同样的形状估计：编码快，验证与修复占大头。

**口径一：1 名熟手独立完成**

```mermaid
gantt
  title Scale-1M 排期（1 名熟手）
  dateFormat  YYYY-MM-DD
  axisFormat  %m/%d
  section 速赢与协议
  01 02 05 速赢与协议   :2026-12-28, 4d
  03 06 速赢与SDK       :2027-01-01, 7d
  04 Hub与连接面        :2027-01-08, 5d
  section 证据
  07 loadgen与基准      :2027-01-13, 7d
  08 基线报告           :2027-01-20, 2d
  section 控制面
  09 接口与脚本         :2027-01-22, 7d
  10 切换               :2027-01-29, 8d
  11 清理与自审         :2027-02-08, 8d
  12 presence           :2027-02-16, 4d
  13 检查点             :2027-02-22, 5d
  section 风暴
  14 准入与限流         :2027-03-01, 4d
  15 排空与应答         :2027-03-05, 5d
  section 热路径
  16 实时总线           :2027-03-10, 7d
  17 扇出               :2027-03-17, 8d
  18 攒批               :2027-03-25, 2d
  22 presence攒批        :2027-03-27, 3d
  section Cell与收口
  19 Cell               :2027-03-29, 3d
  20 文档               :2027-04-01, 2d
  21 压测与长稳         :2027-04-05, 5d
  缓冲                  :2027-04-12, 5d
```

| 里程碑 | 日历 | 日期 | 累计人周 | 交付 | 门禁 |
| --- | --- | --- | --- | --- | --- |
| M1 速赢 | W3 | 2027-01-12 | 2.4 | S1M-01–06 | 现有测试全绿；协议无变化；重连间隔呈抖动分布 |
| M0 基线 | W4 | 2027-01-21 | 3.7 | S1M-07、08 | §1.2 的包络被实测数字回填或修正 |
| M2 控制面 | W9 | 2027-02-26 | 8.9 | S1M-09–13 | 35 万连接稳态：每节点每 30 s 的 Redis 命令数 ≈ 本地会话数 / 1000；kill 节点只遍历死节点的 owner 集合；30 s Redis 中断零误判 |
| M3 风暴 | W11 | 2027-03-09 | 10.4 | S1M-14、15 | 35 万连接：kill 掉 3.5 万会话的节点后 resume p99 ≤ 30 s；滚动排空零 3503 |
| M4 热路径 | W14 | 2027-03-29 | 13.5 | S1M-16–18、22 | 35 万连接：每次发布 1 个往返；3 倍突发零 seq gap；3 万订阅频道的投递 p99 较 M0 降一个数量级；presence 攒批频道 join 风暴单节点帧率 ≤ 本地订阅者 × 10/s |
| M5 Cell | W14 | 2027-03-31 | 14.1 | S1M-19 | 2 个 Cell：跨 Cell 的 resume 被 Redirect 回归属 Cell 并恢复 |
| M6 验收 | W15 | 2027-04-09 | 15.3 | S1M-20、21 | 100 万连接全部场景（含万人房间专项）+ 24 h 长稳 + 文档一致，即发版门禁 |
| 缓冲 | W16 | 2027-04-16 | +1.0 | — | — |

M2–M5 的门禁在 35 万连接（10 节点 × 3.5 万）上做，全量 100 万只在 M6 做一次。

**口径二：仓库近期节奏（实现 agent 并行，维护者验收）**

并行度受 §5.1 串行表的约束：只有不落在同一文件上的 PR 才同时开工。

| 周 | 并行内容 | 里程碑 |
| --- | --- | --- |
| W1（2026-12-28） | 01、02、05；03、04 | — |
| W2（2027-01-04） | 06；07 | M1：R1 可发版 |
| W3（2027-01-11） | 08；09；16 | M0 |
| W4（2027-01-18） | 10；17 | — |
| W5（2027-01-25） | 11 → 12 → 18 → 22（在 `node.go` 上依次提交；22 的 SDK 部分排在 06 之后） | — |
| W6（2027-02-01） | 13 → 14（在 `cluster_resume.go` 上依次提交） | M2 |
| W7（2027-02-08） | 15；19；20 | M3、M4、M5 |
| W8（2027-02-15） | 21：35 万规模全部场景与修复循环 | — |
| W9（2027-02-22） | 21：100 万全量与 24 h 长稳 | M6 |
| W10（2027-03-01） | 缓冲 | — |

**环境需求**（规格是估算，以 M0 实测的每连接内存回填）

| 用途 | 服务端 | 压测机 | Redis |
| --- | --- | --- | --- |
| M0 基线 | 1 节点与 3 节点各一组，16 核 32 GB | 1 台，16 核 32 GB，单进程 5 万连接 | 1 个实例 |
| M2–M5 | 10 节点 × 3.5 万 | 2–3 台，共 7 个 loadgen 进程 | 1 个分片 |
| M6 | 35–40 节点 | 7 台，共 20 个 loadgen 进程 | 1 个分片，32 GB |

压测环境要在 W3（口径一）或 W2（口径二）之前到位，否则 M0 顺延，编码不停。

### 5.3 各阶段说明

**速赢（S1M-01–04，列车 R1）**

- 不改协议、不改节点之间的协作方式。
- 验收：现有测试全绿；每次发布 1 个 Redis 往返；loadgen 稳态场景下 SDK 的重连间隔呈抖动分布；按 user 展开 1 万个会话只有 1 次 `MGET` 往返。

**证据（S1M-07、08）**

- 新增 `cmd/loadgen`：WebSocket / gRPC 压测客户端。参数：`-conns`、`-ramp`（连接 / s）、`-sub-per-conn`、`-pub-rate`、`-room-size`、`-churn`（每分钟断重连比例）、`-duration`。输出：各断连码计数、resume 延迟直方图、端到端延迟直方图、每频道 seq gap 计数、重连次数。
- 新增基准：`BenchmarkHubBroadcastPublications`（S = 100 / 1k / 1w / 3w）、`BenchmarkRedisBrokerPublish`（需 Redis）、`BenchmarkResumeRemote`（需 Redis）。
- 产出基线报告：单节点 5 万连接的每连接 RSS 增量、goroutine 数、稳态 Redis 命令率（应能看到 §2.1 #2 的每连接 7 命令 / 30 s）、发布的往返耗时分解、单条 pub/sub 连接的消费上限。
- 验证：`go test ./... -race`、`mise run lint`。
- 实测与 §1.2 不符时，按 §5.1 的依赖重排 S1M-09–19、22 的顺序；两条验收不变量不变。

**控制面（S1M-09–13，整体替换）**

- 改动：§3.2 全部（键布局、三个脚本、删除每 ping 刷新、三段式清理、节点自审、presence、用户索引、偏移 HASH、resume 检查点）+ 节点租约 TTL 与稳定窗口规则；`internal/cluster/sim` 与 noop 目录同步新语义。
- 验收：100 万模拟会话下节点死亡，断言只有死节点的会话被遍历；模拟 30 s Redis 中断，断言零误判；稳态每连接 Redis 写为 0；M0 基线里的每连接 7 命令 / 30 s 归零。
- 验证：`MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/runtime/... ./pkg/redisbroker/... ./internal/cluster/... -race`。
- 升级：整体替换集群。不做数据迁移：旧 `ml2:*` 键带 TTL，会自行过期，新代码不读取、不依赖它们。**升级窗口必须把 broker epoch 键 `RENAME` 到新前缀 `ml:`**（一条命令）：否则新代码读不到旧 epoch，所有带 `recover` 的订阅在首次连接时都会按 epoch reset 从头回放，等于自己制造一次回放风暴。`session_epoch` 计数器（无 TTL）的旧键是无害孤儿，事后清理。
- 回滚：整体替换回上一版本，并把 epoch 键 `RENAME` 回旧前缀。上一版本不识别 `ml:` 前缀的键；残留的无 TTL 会话租约需要手工清理（`ml:cluster:session:lease:*`）。

**风暴（S1M-05、06、14、15）**

- 改动：协议追加（§3.7）、SDK 抖动与 Redirect 处理、准入控制、resume 快速失败与限流、命令总线应答长连接、排空协议、鉴权路径。
- 验收：3 节点集群 kill 掉 3.5 万会话的节点，resume p99 ≤ 30 s，鉴权后端峰值等于 `max_connects_per_second × 存活节点数`；3 节点滚动排空零会话以 3503 结束，重连集中在各自的 `retry_after` 之后。
- 验证：loadgen 场景"节点 kill""滚动排空"；`go test ./sdks/go/...`、`sdks/ts` 的 `npm test`。
- 回滚：三个准入上限设为 0 即不限；排空与 Redirect 的改动按提交回退。

**热路径（S1M-16–18、22）**

- 改动：§3.4 与 §3.5 中尚未由 S1M-02–04 落地的部分，加 presence 可选攒批（§3.4）。
- 验收：每次发布 1 个 Redis 往返；3 万订阅频道的投递 p99 较 M0 基线下降一个数量级；3 倍突发下 seq gap 计数为 0；idle 检测窗口 ≤ 1.25 × `idle_timeout`；presence 攒批频道 join 风暴下单节点帧率 ≤ 本地订阅者 × 10/s。
- 验证：`go test ./... -race`；loadgen 场景"稳态"与"突发"。
- 回滚：攒批与 `live_connections=1` 可经配置恢复旧行为；扇出与 Hub 的改动是内部实现，按提交回退。

**Cell（S1M-19）**

- 改动：`cell_id`、`cluster.cells`、WRONG_CELL Redirect、部署文档。
- 验收：4 个 Cell 共 100 万连接的稳态压测；跨 Cell 重连被 Redirect 到归属 Cell 并完成 resume。
- 回滚：不配置 `cluster.cells` 时行为与 S1M-18 合入后完全一致。

**收口（S1M-20、21）**

- 文档：`docs/developer/02-configuration.md`、`04-cluster.md`、`docs/deployment.md`、`docs/protocol.md`、`README.md`。
- 压测：§7 的全部场景（含万人房间两个专项），先在 35 万连接上跑，再在 100 万连接上跑，外加 24 h 长稳。报告落 `docs/testing/`。
- 门禁：§1.4 的六条成功标准都有对应的实测数字。

## 6. 风险与对策

| 风险 | 对策 |
| --- | --- |
| 无 TTL 租约泄漏（清理执行者中途死亡） | 执行权锁过期后由下一个成员接力；全部步骤 owner-exact、幂等；节点自审；抽样指标 `cluster_orphan_sessions` |
| Redis 故障转移慢于 20 s | 稳定窗口规则 + 既有的直接 GET 复核 + 永不清理自己。中断期间发布本来就不通，没有额外损失 |
| 信任客户端游标 | epoch 必须一致；游标只影响客户端自己，等同于 `fresh`；快照仍是下限 |
| 非阻塞扇出改变 Max Written 的回填时机 | detach 时在队的帧不回填；复用 B1 §8 的测试矩阵 |
| `Receive()` 循环把消费停滞变成连接阻塞 | 要求配置 Redis 输出缓冲上限；持久化频道靠 stream catch-up 追平；transient 频道丢消息是现有已文档化的限制 |
| 自审漏掉被裁剪的 Evict | 自审上界 30 s，与今天的 ping 节流上界相同；`SessionDualActivationSeconds` 指标继续观测 |
| 攒批默认开启带来延迟 | 只影响 ≥ 256 本地订阅的频道；可配置关闭；发版说明写明 |
| 准入拒绝掉合法的重连 | `retry_after` + 抖动把负载摊开；容量规划留出一个节点的余量 |
| 排空窗口超过进程关闭预算 | 配置校验拒绝；部署文档要求终止宽限期 ≥ `drain_window + 15 s` |
| Cell 配置重叠导致会话分裂 | 配置校验 + 启动告警；`cell_id` 让跨 Cell 的 resume 被 Redirect 回归属 Cell |
| 升级需要整体替换集群 | 维护窗口；用 S1M-07 的 loadgen 在预发环境演练"整体替换 → 全量重连" |
| presence 开启的大频道被 join 风暴挤占投递预算 | `presence: false`（最省）或 `presence_batching: true`（帧率 ≤ 窗口倒数 × 订阅数）；容量规划把 join 率 × 订阅数计入投递预算；loadgen 万人房间两种形态都实测 |
| 大频道节点死亡的回放洪峰超出预算 | policy 按房间规模收紧 `history_size`；LB 均摊；B4 分页恢复；`resume_replay_rate` 兜底限流 |
| 实测与 §1.2 的假设不符 | PR 之间按依赖解耦；按实测重排顺序，两条验收不变量不变 |
| 压测环境晚于 W3 到位 | M0 是后续门禁的标尺。不到位时先做 S1M-09–13，门禁顺延，编码不停 |
| 实现 agent 快，验收成为瓶颈 | 每个 PR 的规格先写验收断言（loadgen 场景与指标阈值），验收只对断言 |
| 并行会话在同一文件上冲突 | §5.1 的串行表；只有不共享文件的 PR 才并行 |

## 7. 测试策略

**单元**

- 三个脚本的谓词矩阵：claim 的三条分支；CAS 在所有权转移时挪动 owner 集合；release 在 lease 缺失、owner 匹配、owner 不匹配下的行为。
- `recoveryCursor`：S / H / C 的全部组合（8 种）× epoch 一致 / 不一致。
- Redirect 帧的编解码；3515 / 3516 在两个 SDK 中都不是终态；抖动退避的分布（上界、均值）。
- `recoveryCursor` 之外的既有 B1 测试矩阵全部保持通过（Snapshot wins 一例按 §10 更新断言）。

**仿真**（`internal/cluster/sim`）

- 20 万模拟会话下节点死亡：只有死节点的 owner 集合被遍历，其他节点零 SCAN。
- 模拟 30 s Redis 中断后恢复：零 OnLeave。
- 三段式清理的接力：第一个执行者在每一段中断，第二个从记录处继续，结果一致。
- 丢失 Evict：删除收件箱中的 Evict 后，自审在 `reconcile_interval` 内 fence 旧 attachment。

**集成**（需 Redis：`docker run --rm -p 6379:6379 redis:7-alpine`，`MESSAGELOOP_TEST_REDIS_REQUIRED=1`）

- 3 节点 kill 节点；3 节点滚动排空；节点与 Redis 分区时的 fenced publish 与异地恢复。
- 整体替换升级：旧格式的键在场时新节点行为不变；broker epoch 保持，首次连接不触发 epoch reset 回放。

**压测**（loadgen）

| 场景 | 断言 |
| --- | --- |
| 稳态：100 万连接、500 万投递 / s | 接收端各频道 seq 连续；Redis 命令率与连接数无关；无 3512 |
| 节点 kill | resume p99 ≤ 30 s；鉴权后端峰值受控；无 3515 级联 |
| Redis 故障转移 | 零误判；恢复后无孤儿会话 |
| 滚动发布 | 零 3503；单节点排空在 `drain_window` 内 |
| 万人房间：presence=off、1 万订阅、200 msg/s、60 s 万人涌入 | 集群投递 ≤ 500 万/s、单节点 ≤ 15 万/s；零级联断开；涌入后 presence 集合无孤儿 |
| 万人房间：presence=on + `presence_batching`、万人涌入 | 单节点帧率 ≤ 本地订阅者 × 10/s（100 ms 窗口）；零级联断开；批内事件 gen 序保持、本人不收自己的 join |
| 万人房间：含 1 万订阅者的节点死亡 | 回放洪峰在 `resume_replay_rate` 预算内完成；resume p99 ≤ 30 s |

压测以 WS 与 gRPC 为主力传输；QUIC/KCP 不进百万级压测，由既有单测加小规模冒烟覆盖（它们与 WS/gRPC 共用同一 Session / Hub / broker 路径，差异只在传输层内部实现）。

**混沌**

- 节点与 Redis 之间分区（与客户端保持连通）：它的发布在租约 TTL 内被 fenced，会话在租约过期后异地恢复，无双活。

## 8. 明确不做的事

| 不做 | 原因 | 重开条件 |
| --- | --- | --- |
| Cell 内按 Slot 分片消息面 | 破坏 fenced publish 的原子性（§4） | 单个命名空间持续超过单 Cell 的发布上限 |
| edge/core 拆分，或由节点自己定序 | 要重做定序、history、epoch 机制 | 不在本设计的容量包络内 |
| gossip 成员管理 | 多一个子系统；Redis 租约已是清理的权威 | 需要亚秒级检测 |
| 节点间 mesh 数据面、中继树 | 单消费者循环才是上限，分片连接即可解决 | 单 Cell 的发布持续超过 Redis 分片上限 |
| 中心时间轮 | 只省栈内存 | 单节点密度超过 10 万连接 |
| 发布侧 group commit / 流水线 | Redis CPU 才是上限，不是往返 | M0 基线显示连接池是瓶颈 |
| 客户端投递 ACK、exactly-once | B1 明确排除 | — |
| 跨 Cell 频道、多区域 | 内核文档明确禁止跨区域 Directory Bind | — |
| 提高收件箱 `MAXLEN` | 自审已兜底；无界收件箱有内存风险 | — |

## 9. 改动面清单

| 模块 | 文件 | 改动 |
| --- | --- | --- |
| runtime | `internal/runtime/cluster_state.go`、`cluster_repair.go`、`cluster_resume.go`、`cluster_commands.go`、`cluster_user_index.go` | 节点作用域所有权、三段式清理、自审、resume 快速失败、稳定窗口、用户索引展开 |
| runtime | `internal/runtime/node.go`、`recover.go`、`broadcast_batcher.go`、`defaults.go` | 占用去重表、projection 批量、resume 检查点、阈值检查、排空、默认值 |
| redisbroker | `pkg/redisbroker/cluster_directory.go`、`presence_redis.go`、`cluster_query_store.go`、`cluster_command_bus.go` | 三个脚本、presence、projection、应答长连接 |
| redisbroker | `pkg/redisbroker/redis.go`、`history.go`、`pubsub.go`、`options.go` | 去 `first_retained`、分片 pub/sub、`Receive()` 循环、新配置、键前缀常量更名（`ml2:` → `ml:`） |
| session | `internal/session/hub.go`、`session.go`、`client.go`、`heartbeat.go`、`operation.go` | 索引分片、非阻塞扇出、`MergeMaxWrittenOffset`、删每 ping 刷新、idle tick、context |
| cluster | `internal/cluster/contracts.go`、`state.go`、`sim/*` | 接口扩展与仿真同步 |
| config / 启动 | `internal/config/config.go`、`cmd/server/main.go`、`cmd/server/runtime.go`、`cmd/server/envconfig.go` | 新配置与校验、准入、排空、预检；新键的环境变量覆盖入允许清单 |
| metrics | `internal/metrics/metrics.go` | §3.8 的新指标 |
| proxy | `internal/proxy/proxy.go`、`http.go` | 鉴权超时、连接池、可选缓存 |
| wire / protocol | `internal/wire/disconnect.go`、`protocol/` | 3515、3516 |
| proto | `proto/messageloop/client/v2/service.proto` 及生成物 | `cell_id`、`Redirect`、`RedirectReason`、`PresenceBatch` |
| SDK | `sdks/go/client.go`、`options.go`、`disconnect.go`；`sdks/ts/src/client/*` | 抖动、`retry_after`、Redirect、`presence_batch` 解析 |
| 工具 | `cmd/loadgen/`（新增） | 压测客户端 |
| 文档 | `docs/developer/02-configuration.md`、`04-cluster.md`、`docs/deployment.md`、`docs/protocol.md` | 配置、集群、部署（`LimitNOFILE`、Redis 输出缓冲上限、终止宽限期）、断连码 |

## 10. 评审重点：需要确认的语义变化

以下决策都已经裁决，但它们改变了现有可观察的行为，评审时值得逐条确认：

| # | 变化 | 今天 | 目标 | 为什么必须改 |
| --- | --- | --- | --- | --- |
| 1 | 会话租约不再有 TTL，也不再按 ping 续期 | 600 s（或按心跳推导），每次 ping CAS 续期 | 无 TTL；detached 保留期由 `resume_window` 显式控制 | 每连接 7 命令 / 30 s 的稳态写 |
| 2 | 节点死亡后的恢复窗口 | 约 90–95 s 后租约被删，`resumed=false` | 20 s 起可接管；20 s + `resume_window` 内可完整恢复 | 检测提速 + 单执行者清理 |
| 3 | resume 检查点 | 快照偏移优先；快照无偏移则 skip | `max(S, H, C)`；三者皆无才 skip | 停止按 ping 持久化偏移 |
| 4 | SIGTERM 排空 | 全部会话收到 3503（终态） | Redirect + 3516（可重连），客户端按 `retry_after` 错峰重连 | 滚动发布零丢失 |
| 5 | 攒批投递 | 默认关闭 | 默认开启 | 大频道 N×M → N×(M/batch) |
| 6 | 协议与兼容 | 服务端对旧 SDK 妥协（能力协商、错峰） | 新增 `cell_id` × 2、`Redirect`、码 3515 / 3516；不做 caps 协商；旧 SDK 不受支持；不支持混合版本集群 | 维护者裁决不要求向后兼容；风暴控制需要带内 `retry_after` 与重定向 |
| 7 | `first_retained` 标记键、用户索引成员键 | 存在 | 废弃（旧键随 TTL 过期） | 每次发布少 2 个往返；每连接少一个键 |
| 8 | presence 成员 | TTL 60 s，按 ping 续期 | 无 TTL，显式移除 + owner 存活过滤 | 同 #1 |
| 9 | idle 检测窗口 | 检测周期 = `idle_timeout`，实际窗口 1–2 倍（默认 300–600 s） | 周期 = `idle_timeout / 4`，窗口 ≤ 1.25 倍 | 半开连接更早被收回；3511 更早出现 |
| 10 | 鉴权超时 | `proxy[].timeout` 30 s 同时管鉴权与 RPC | 鉴权 `auth_timeout` 5 s；RPC 仍 30 s | 重连风暴下鉴权挂起从 30 s 收到 5 s |
| 11 | 连接期拒绝 | 无节点级 / 认证前上限，来者不拒 | `max_pending_connections` 5000 / `max_connects_per_second` 1000 默认生效；拒绝发 `Redirect` + 3515 | 防连接风暴压垮单节点（评审 P1-12） |
