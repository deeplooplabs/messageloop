# S1M-11 规格 — 三段式死亡清理、节点自审、节点租约 TTL 与稳定窗口

| 字段 | 值 |
| --- | --- |
| 状态 | 实施（2026-12-26 派发） |
| 设计依据 | [百万并发集群设计](../2026-12-26-million-connection-cluster.md) §3.2 节点死亡清理三段式（198-212）、节点自审（214-224）、§3.3 检测（278-281：TTL 20s/续期 /4/成员扫描 2s/稳定窗口）、§3.8 指标（cluster_orphan_sessions / cleanup_lag_seconds）、§7 仿真（735-740）与集成（744-745） |
| 依赖 | S1M-10（`f0c6916` 已提交：claim/release 脚本 + owner 集合维护 + resume_window 与 Detach 计时全部就位——phase 3 的 `T0+resume_window` 与会话侧窗口语义一致） |
| 列车 | R2（1.2 人周；`node.go` 串行链 03→10→11→12→18→22 第三环） |

## 1. 问题（行号均为当前树）

- **OnLeave 即时全量删**（`cluster_repair.go` OnLeave 处理体 `:395-430`：SCAN 全部会话租约 + 逐个 `DeleteSessionLeaseIfOwner`/`DeleteSessionLease`），且**每个存活节点各做一遍**——死亡恢复窗口被压到 ~90-95s，清理成本正比于 死节点会话数 × 存活节点数（§2.1）。
- **`repairUserIndex`**（`cluster_repair.go:264-270`，调用点 `:200`）：每 30s 全量租约 SCAN 重建用户索引——正比于全集群会话数；10 的 claim/release 脚本已维护索引条目，重建失去必要性。
- **节点租约 TTL 90s/30s 续期 + 成员扫描默认 5s**（`cluster_repair.go:30`、`clusterNodeLeaseManager` `cluster_state.go:549-720`）——死亡检测起步 90s。
- **无稳定窗口规则**：一次超过 TTL 的 Redis 故障转移会被当成全体死亡（§3.3:281 的反面）。
- **收件箱 `MAXLEN` 10000 裁剪掉的 Evict 无兜底**（§3.3:292 尾句点名由自审兜底）。

## 2. 三段式死亡清理（§3.2 200-212）

### 2.1 执行权与状态

- 键：状态记录 `ml:cluster:cleanup:{node}:{inc}`（HASH：`detected_at`、`phase`）；执行权 `…:lock`（`SET NX PX 300000`）——键函数落 `pkg/redisbroker`（`ClusterPrefix` 命名空间）。
- OnLeave 触发改为**抢锁**：抢到的节点进入清理循环；没抢到的直接返回（零成本）。执行者中途死亡 → 锁过期 → 下一个成员从记录的 phase 继续。

### 2.2 三段（照设计 §3.2 表）

| 段 | 时间 | 动作 |
| --- | --- | --- |
| 1 | T0（确认死亡：节点租约消失 + 直接 GET 复核 + 稳定窗口满足） | 写 cleanup 记录（detected_at、phase=0）。**不做任何删除**——死主会话已可 resume 接管（既有死主绕过规则） |
| 2 | T0 + `cluster.presence_grace`（默认 60s） | `SSCAN` 死主 owner 集合（1000/批）→ `MGET` 租约 → 仍属该 incarnation 的会话：按 snapshot 的订阅逐频道移除 presence（`presenceRemoveScript`）+ 合成 leave（限速 `cluster.leave_rate` 默认 2000/s）；phase=1 写回 |
| 3 | T0 + `resume_window`（本节点配置；部署一致性前提） | 仍属该 incarnation 的会话批量 `ReleaseSessionState`（pipeline 100）→ 删 owner 集合键与 cleanup 记录 |

- 全段 owner-exact / 幂等：被 resume 接管的会话（租约已指向新主）在每段都被跳过。
- 清理循环：执行者每 tick（如 1s，裁量）重读记录与当前时间推进段；中断恢复依赖记录的 phase。

### 2.3 目录接口扩展

- 新可选接口（照 09/10 的 claim/release 断言模式）：`SessionStateCleaner`——三段执行的最小面：`TryBeginSessionCleanup(ctx, nodeID, incarnationID) (began bool, detectedAt time.Time, phase int, err error)`、`AdvanceSessionCleanup(ctx, nodeID, incarnationID, detectedAt, phase) (next int, remaining int, err error)`（内含锁与记录；Redis 实现脚本化或 pipeline 组合、sim 内存镜像、noop 返回零值）——**实现形态由 agent 定**（可与执行者循环的拆分不同），报告说明；接口语义不变式：段内动作幂等 + owner-exact + 记录先行。
- owner 集合的 `SSCAN` 枚举（列表面）：Redis 目录补 `ListOwnerSessions(ctx, nodeID, inc)（SSCAN 1000/批，迭代器或回调形态裁量）`；sim 用 `OwnerSessions` 镜像。

## 3. 节点自审（§3.2 214-224）

- repairer 的 repair 周期（30s）改为自审：`SSCAN` **自己的** owner 集合（`ListOwnerSessions(本 node, inc)`）vs 本地 Hub 会话集（`n.hub` 的会话快照）：

| Redis owner 集 | 本地 Hub | 处理 |
| --- | --- | --- |
| 有 | 无 | 孤儿：`releaseSessionState`（ReleaseClusterSessionState 面，10 已就位）；`cluster_orphan_sessions` gauge 计数 |
| 无 | 有，注册超过 30s | GET lease：不存在 → 重新注册（`syncClusterSessionState` 走 claim 路径，10 已就位）；属别的 incarnation → 本地 fence（3502，`disconnectFenced` 等价面） |
| 无 | 有，注册不到 30s | 跳过（注册竞态） |

- 删 `repairUserIndex`（`:264-270` 与 `:200` 调用）——用户索引由 claim/release/CAS 脚本维护（10 已落）；其重建语义测试改自审断言。
- **保留** projection 重发布与死 projection 回收（各自只与本地频道数、节点数成正比）。
- 注册时刻的获取：会话侧已有 `ConnectedAt`（identity snapshot）；自审以 `AddClient` 时间或 `AdoptLeaseVersion` 首次时间计——实现裁量（新会话在 Hub 侧的注册时间戳），报告说明。

## 4. 租约 TTL 与稳定窗口（§3.3 278-281）

- `clusterNodeLeaseManager`（`cluster_state.go:549-720`）：TTL 由 90s 改 `cluster.node_lease_ttl`（默认 20s）；续期间隔由 30s 改 TTL/4（默认 5s）——`renewOnce`（:703）与 Start 的周期常量按配置取值；`ExpiresAt` 字段保留（节点租约不在无 TTL 化范围——它本来就是存活信号）。
- 成员扫描间隔（`cluster_repair.go:30` 默认 5s ±20% jitter）→ `cluster.membership_interval`（默认 2s，**保留 jitter**）。
- **稳定窗口**：每节点记录 `lastRedisErrorAt`（网络/超时类错误；`redis.Nil` 不算）。挂点裁量：目录客户端错误面回调（`redisSessionDirectory` 操作包装）或 Node 侧观察器；报告说明。规则：**只有 `now − lastRedisErrorAt ≥ node_lease_ttl` 才允许 OnLeave 触发清理**；不满足则跳过本轮（下轮重看）。
- 死亡确认（phase 1 的 T0 条件）：成员扫描发现租约消失 + 直接 `GetNodeLease` 复核 + 稳定窗口满足（与 `confirmDeparture` 同模式——grep 定位现行形态）。

## 5. 配置、指标、接线

- `ClusterConfig` 新键：`node_lease_ttl`（默认 20s）、`membership_interval`（默认 2s）、`reconcile_interval`（默认 30s——现行 repair 周期常量改走此键）、`presence_grace`（默认 60s）、`leave_rate`（默认 2000/s）——duration/int 字符串解析 + Validate 非负/正 + envconfig 清单 + 两包测试用例。
- 指标（§3.8 形态，低基数）：`cluster_orphan_sessions`（gauge，自审每轮孤儿数）、`cleanup_lag_seconds`（histogram，各段实际推进时间 − 目标时刻）。
- **`cmd/server/main.go` + `internal/runtime/cluster.go`（NewCluster 的 manager/repairer 构造处）列入文件面**——吸取 S1M-10 的教训：配置键解析后必须注入（TTL/间隔/grace/rate 全链路生效），不留「解析但不生效」的缺口。

## 6. 测试与验收

- 单元/仿真（§7 735-740）：三段式**接力**（第一个执行者在每一段中断——锁被释放、记录保留——第二个从记录处继续，最终状态一致，§7:739）；**只遍历死节点的 owner 集合**、其他节点零 SCAN（§7:738）；自审三分支（孤儿释放 / 缺失重注册 / 缺失 fence 3502 / <30s 跳过）；稳定窗口（注入 `lastRedisErrorAt` 新于 TTL → OnLeave 不触发；30s Redis 中断模拟零误判——§7:753 的可注入简化）；丢失 Evict 的兜底（删收件箱中的 Evict → 自审 30s 内 fence 旧 attachment，§7:740）。
- 集成（Redis REQUIRED）：真节点死亡三段全链路（presence_grace 内异地 resume 不产生合成 leave、grace 后清理完整、最终 owner 集合与记录删除）；phase 幂等（段内重跑零副作用）。
- 既有测试适配面：OnLeave 即时删语义的用例（改三段式终态断言——注意断言属性转移：最终状态一致 + owner-exact + 幂等，不是即时删除）；repairUserIndex 用例（改自审/索引脚本维护断言）；TTL/间隔常量断言（90s→20s 等）。
- 门禁：`MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/cluster/... ./pkg/redisbroker/... ./internal/runtime/... ./internal/session/... ./internal/config/... ./cmd/server/... -count=1`；`go build ./...`；gofmt；lint 0；基线复跑（`BenchmarkResumeRemote -benchtime=5x`、`BenchmarkRedisBrokerPublish -benchtime=100x`）。

## 7. 非目标

- presence 显式化（成员无 TTL + owner 存活过滤 + ghost leave 退役，§3.2 226-232）与用户索引去成员键——S1M-12（本 PR phase 2 用现行 `presenceRemoveScript` + 成员 TTL 模型完成清理）。
- resume 快速失败（SERVER_BUSY + retry_after）、`takeover_timeout`、`max_concurrent_resumes`、`resume_replay_rate`——S1M-14（§3.3 285-288）。
- 排空协议与命令总线应答长连接——S1M-15（§3.3 290-292；被裁剪 Evict 的兜底即本 PR 自审）。
- offsets HASH 写入面与 resume 检查点三值——S1M-13。
- 死主绕过规则的改动——既有语义原样（10 已复核）；`resume_window` 跨节点配置差异的仲裁——不做（部署一致性前提）。