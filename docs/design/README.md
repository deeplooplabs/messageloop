# 设计文档

本目录存放尚未（或刚刚）落入实现的产品/协议设计。已落地的行为以源码和 [开发者文档](../developer/README.md) 为准。

| 文档 | 状态 | 说明 |
| --- | --- | --- |
| [独立版本 v2（不向后兼容）](../v2/README.md) | Draft | 内核重设靶心、评审、A0/A1 第三方规格；与本目录 v1.0 规格分列 |
| [v1.0 功能缺口设计](v1.0-platform-gaps.md) | Approved | Subscribe 恢复、Presence、按 user、心跳、客户端 Survey、通配 presence、频道策略；含 Key Decisions、排期、PR Plan |
| [Admin API Key 鉴权与按 Namespace 权限控制](2026-09-16-admin-api-key-authz.md) | 已实现（dogfooding） | proxy 托管 Key 校验（mlbridge→Torchwood 复用 TW Key 体系 + `messageloop.*` 服务前缀标签）；scope 层 + census 双测试补机制缺口；三仓协同；dogfooding 免兼容 |
| [架构评审与深化裁决](2026-10-04-architecture-review-decisions.md) | 已裁决（分批实施中） | 六个 deepening 候选（Takeover / Transport seam / Recover 契约 / Node 切片 / 钳制下沉 / 浅 seam 三修）+ D1-D21 裁决与批次门槛；对 KD-\* 与 authz D\*/G\* 只引用不重裁 |
| [RPC 一致性 hash 路由与服务注册发现](2026-10-15-rpc-consistent-hash-routing.md) | 已实现 | v1.1：proxy 服务发现型后端 + 按键 Rendezvous 定向（战斗服场景）；lynx v1.19.0 `KeyedPicker`/`RendezvousPicker`；PR-A/B/C 已实现（2026-10-15）；[提案](../proposals/2026-10-15-rpc-consistent-hash-routing.md)已 Accepted |
| [百万并发连接集群设计](2026-12-26-million-connection-cluster.md) | Accepted（2026-12-26 评审通过，实施中） | 控制面改为节点作用域所有权（稳态无每连接 Redis 写、去掉全量 SCAN）、节点死亡检测 90s→20s 与重连/排空风暴控制、消息面热路径（发布 1 个往返、分片 pub/sub、非阻塞扇出）、单频道万级订阅专项（presence 治理含可选攒批、恢复洪峰算术）、Cell 水平扩展；含裁决、PR 计划与排期、风险回滚、测试矩阵与需确认的语义变化清单 |
| [协议发布前审查](2026-12-26-protocol-release-review.md) | 已实施（2026-12-27 评审通过，2026-12-29 PRR-01 至 PRR-15 全部落地并验收；工作树未提交；遗留小项见 §11.5） | 对外发布前的协议审查：client / shared / proxy / server v2 五个 proto 与 `docs/protocol.md` 逐条对照实现和两套 SDK；9 项发布阻断（1 项已随 S1M-15 解决）、28 项发布前应修、17 项清理、23 处文档勘误；2026-12-27 按新基线逐条复核（§2.1），并经七路独立复核（§2.2，无结论被推翻，纠正 6 处事实错误）；§9 与 Ably、Pusher、PubNub、Centrifugo、Socket.IO、NATS JetStream、MQTT 5、Kafka 做能力覆盖对照（29 项：覆盖 7、优势 4、缺口 10）；含建议的字段号（与集群设计 §3.7 已核对）和 26 条决策；实施拆为 PRR-01 至 PRR-15，全部完成 |
| [lynx → igniti 基础框架迁移](2026-12-27-lynx-to-igniti-migration.md) | Approved（实施中：igniti I1-I3 已发布 tag，M1-M3 已落 main，M4 收尾） | 基础框架从 lynxland（lynx v1.21.0 + registry/registry-redis/zap + x，45 文件）迁到 deeplooplabs/igniti；2026-12-27 五项拍板（tag 发布接入 / 日志 internal/log shim 逐字节复刻 x-log、zap 后端保留 / 缺口在 igniti 仓库补齐 / 评审后实施 / D5 basics→builtin 更名）；igniti 侧 3 PR+6 tag（registry endpoint 模型+Resolver+Picker、registry-redis 模块、更名）；messageloop 侧 4 PR（log shim 36 文件、registry 切换——响应删 version/tags 增 status/endpoints、bootstrap 重写——igniti.Run+四步 drain 三段映射 30/10/5s+env tag 88 键、构建文档）；技术债两笔在档（§6.1 shim、§6.1b config 指针 env 包装层待 igniti 补能力后收敛） |
| [产品 ROADMAP](../../ROADMAP.md) | Approved | v0.2 → v1.0 → v1.x 能力地图与排期摘要 |
| [PR-01 实现规格](tasks/pr-01-protocol.md) | Accepted | 冻结 v1.0 proto 字段号；[第三方 prompt](tasks/pr-01-prompt.md) |
| [PR-02 实现规格](tasks/pr-02-channel-policy.md) | Accepted | 频道前缀策略引擎；[第三方 prompt](tasks/pr-02-prompt.md) |
| [PR-03 实现规格](tasks/pr-03-recover.md) | Accepted | Subscribe/Connect 共用恢复；[第三方 prompt](tasks/pr-03-prompt.md) |
| [PR-04a 实现规格](tasks/pr-04a-presence.md) | Accepted | Presence 本节点一等事件（不 emit）；[第三方 prompt](tasks/pr-04a-prompt.md) |
| [PR-04b 实现规格](tasks/pr-04b-presence-emit.md) | Accepted | Presence `cluster_emit` 门闩；[第三方 prompt](tasks/pr-04b-prompt.md) |
| [PR-05 实现规格](tasks/pr-05-heartbeat.md) | Accepted | 服务端 ping + 秒级 idle；[第三方 prompt](tasks/pr-05-prompt.md) |
| [PR-06 实现规格](tasks/pr-06-admin-user.md) | Accepted | Admin 按 user 投递/断开/订阅；[第三方 prompt](tasks/pr-06-prompt.md) |
| [PR-07 实现规格](tasks/pr-07-survey.md) | Accepted | 客户端发起 Survey；[第三方 prompt](tasks/pr-07-prompt.md) |
| [PR-08 实现规格](tasks/pr-08-sdk-go.md) | Accepted | Go SDK v1.0 API；[第三方 prompt](tasks/pr-08-prompt.md) |
| [PR-09 实现规格](tasks/pr-09-sdk-ts.md) | Accepted | TypeScript SDK v1.0 API；[第三方 prompt](tasks/pr-09-prompt.md) |
| [PR-10 实现规格](tasks/pr-10-docs.md) | Accepted | 文档对齐 + 集群 e2e；[第三方 prompt](tasks/pr-10-prompt.md) |

历史设计（已归档实现记录）见 [docs/archive](../archive/) 与 [docs/superpowers/specs](../superpowers/specs/)。
