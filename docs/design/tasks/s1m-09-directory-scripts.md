# S1M-09 规格 — 目录接口与三个脚本 + 键前缀 `ml:`

| 字段 | 值 |
| --- | --- |
| 状态 | 实施（2026-12-26 派发） |
| 设计依据 | [百万并发集群设计](../2026-12-26-million-connection-cluster.md) §3.2 键布局（127-142）、生命周期之注册/订阅变化/接管/注销段（146-197）、§4 键前缀裁决（488）、§5.3 升级/回滚窗口（675-676）、§7 单元谓词矩阵（730）与集成行（745） |
| 依赖 | —（`internal/cluster` 与 `pkg/redisbroker` 当前树状态 = S1M-03 已落：`SessionLeaseBatchGetter`（contracts.go:148）、sim 批量读（sim/directory.go:198）、Redis MGET（cluster_directory.go） |
| 列车 | R2 规模化（整体替换发布；09→10 是接口落地与调用方切换的串行对） |

## 1. 问题

1. 目标控制面（节点作用域所有权）需要三个新的目录操作：注册 `claimSessionState`、CAS 扩展（owner 集合挪动）、注销 `releaseSessionState`（§3.2 生命周期）。S1M-10 切换调用方，本 PR 先把接口、三个 Lua 脚本与三后端（Redis / sim / noop）铺好，10 直接切换。
2. 键前缀全命名空间 `ml2:` → `ml:`（维护者裁决 §4：协议代际不进键名）。9 个默认前缀 + cluster 模式 `{messageloop}` 形态 + epoch 键 + 命令总线三前缀（`pkg/redisbroker/options.go:10-31`）。
3. epoch 键无 TTL：升级窗口必须 `RENAME ml2:broker:epoch → ml:broker:epoch`（否则 recover 订阅全部 epoch reset 回放风暴，§5.3:675）；回滚窗口 `RENAME` 回去（:676）。不做自动迁移——运维步骤 + 集成测试锁行为。

## 2. 目录接口扩展（internal/cluster）

### 2.1 SessionDirectory 新增方法（contracts.go:70-91）

```go
// ClaimSessionState registers or re-enters a session's cluster state in one
// round trip (§3.2 注册): absent lease → allocate epoch, write lease (no TTL) +
// snapshot, join the owner set; same-fence re-entry → refresh snapshot,
// idempotent SADD; any other owner → claim refused, nothing written.
// leaseVersion carries the adopted epoch either way.
ClaimSessionState(ctx context.Context, lease *ClusterSessionLease, snapshot *ClusterSessionSnapshot, snapshotTTL time.Duration) (claimed bool, leaseVersion uint64, err error)

// ReleaseSessionState performs the owner-exact cleanup of one session's
// cluster state in one round trip (§3.2 注销): lease absent or owned by
// expectedOwner → delete lease, snapshot and offsets, SREM owner set and user
// set; any other owner → released=false, nothing written.
// namespace/userID key the user-set entry; empty userID keys the owner set
// key itself (SREM idempotent, the entry must go anyway).
ReleaseSessionState(ctx context.Context, sessionID string, expectedOwner ClusterNodeProjection, namespace, userID string) (released bool, err error)
```

- `ClusterSessionLease.ExpiresAt`（state.go:41）**本 PR 不删**——结构字段与 `sessionLeaseTTL` 的清理属 S1M-10（调用方切换 + 删每 ping 刷新时一并收）；脚本只是不再写 PX。
- `SessionStateCompareAndSwapper`（state.go:97-99 可选接口）**签名不变**；`leaseTTL` 参数在 Redis 实现里对 lease SET 不再生效（PX 去除），文档注明"S1M-09 起被忽略，10 清理"。
- 用户索引 member 键的废弃是 S1M-12（"用户索引去成员键"），本 PR 不动 `AddUserSession`/`RemoveUserSession` 行为，只随前缀改键名。

### 2.2 三后端

- **Redis**（pkg/redisbroker/cluster_directory.go）：三脚本见 §3；`ClaimSessionState` 内用户会话集合 `SADD` 与脚本同一 pipeline（§3.2 "同一 pipeline 里跟上"，连接路径 1 往返——10 切换时生效）。
- **sim**（internal/cluster/sim/directory.go）：owner 集合镜像为 `map[nodeIncarnation]map[string]struct{}`；三分支 claim、转移挪集合、release owner-exact 全语义在内存复刻；既有 `CompareAndSwapSessionState`（:130）扩展同款语义；03 的批量读保留。
- **noop**（internal/runtime/cluster_state.go `noopSessionDirectory`）：`ClaimSessionState` 返回 `(false, 0, nil)`；`ReleaseSessionState` 返回 `(false, nil)`；`CompareAndSwapSessionState` 不实现（照旧走两步回退）。

## 3. 三个 Lua 脚本（pkg/redisbroker）

### 3.1 claimSessionStateScript（新增）

```
KEYS: 1 lease, 2 snapshot, 3 epoch counter, 4 owner_sessions(self)
ARGV: 1 desired lease JSON, 2 snapshot JSON, 3 snapshot TTL ms, 4 owner-set TTL ms (24h)
  lease 不存在                        → INCR epoch，SET lease（无 PX）、SET snapshot PX ARGV[3]，SADD KEYS[4]，EXPIRE KEYS[4] ARGV[4]，返回 {1, epoch}
  lease 属于 (self, self) 且版本等于本地采纳值 → 只刷新 snapshot（PX ARGV[3]），SADD 幂等，EXPIRE KEYS[4] ARGV[4]，返回 {1, 采纳版本}
  其余                                → 返回 {0, 0}，不动任何键
```

- 谓词照设计 §3.2 注册段原文；epoch 分配沿用 `SessionLeaseVersionAllocator` 语义（state.go:101 注释：所有权变化永不复用版本）。
- owner 集合键：`d.ownerSessionsKey(nodeID, incarnationID)` = `ClusterPrefix + "owner:" + node + ":" + inc + ":sessions"`——**`owner:` 前缀刻意避开节点租约 SCAN 前缀 `ClusterNodePrefix`**（§3.2:142）。

### 3.2 CAS 扩展（两个脚本同语义）

`compareAndSwapSessionStateScript`（cluster_directory.go:255-306，lease+snapshot 原子版）与 `compareAndSwapSessionLeaseScript`（lease-only，`CompareAndSwapSessionLease` :131 用）**都**扩展：

```
KEYS 追加：owner_sessions(self)、owner_sessions(expected owner)
  CAS 成功（所有权转移）时：SREM 旧 owner 集合、SADD 新 owner 集合（expected 为空集合键时跳过 SREM）
  lease 的 SET 去掉 PX（无 TTL）
  比较谓词（SessionID/NodeID/IncarnationID/LeaseVersion 四字段）、epoch 分配、返回值：不变
```

- 两脚本必须同语义：takeover（cluster_resume.go:98 走 lease-only CAS）与订阅 saga（state 版）都是租约所有权写入点，只扩一个会让 owner 集合与租约的所有权错位。
- 同-fence 刷新（expected == desired 的 owner）也 SADD 幂等 + EXPIRE 刷新。

### 3.3 releaseSessionStateScript（新增）

```
KEYS: 1 lease, 2 snapshot, 3 offsets, 4 owner_sessions(owner), 5 user_sessions
ARGV: 1 node_id, 2 incarnation_id, 3 session_id
  lease 不存在，或 lease 属于 (ARGV[1], ARGV[2]) → DEL 1/2/3，SREM KEYS[4] sid，SREM KEYS[5] sid，返回 1
  其余                                  → 返回 0，不动任何键
```

- owner-exact 比较照 `deleteSessionLeaseIfOwnerScript`（cluster_directory.go:454）的既有语义：并发接管刚改写的新租约永不被删。
- `ml:cluster:session:offsets:{sid}`（HASH）键本 PR 只**定义 + 由 release 删除**：`d.sessionOffsetsKey(sessionID)` = `ClusterPrefix + "session:offsets:" + sid`；写入面（detach/interval 刷）是 S1M-13。
- epoch 计数器键（`session_epoch:{sid}`）**不删**（无 TTL 孤儿，裁决：无害，事后清理，§4:488）。

## 4. 键前缀重命名（options.go:10-31）

- 全部 `ml2:` 常量改 `ml:`：`defaultStreamPrefix`/`PubSubPrefix`/`PresencePrefix`/`ClusterPrefix`/`ClusterNodePrefix`/`SessionLeasePrefix`/`SessionSnapshotPrefix`/`ChannelPrefix`/`defaultEpochKey`；cluster 模式形态 `"ml:" + clusterKeyTag + ":..."` ×7 含 `clusterModeEpochKey` 与命令总线三前缀（`cmd:stream/reply/state`）。
- 语义不变的项：`clusterKeyTag = "{messageloop}"`（同 Slot 单槽兼容模式，Options 注释 :44-49 原样保留）；全部脚本的原子性不变。
- **升级/回滚窗口（§5.3:675-676 裁决原文落进代码注释与文档）**：不做自动迁移。`ml:broker:epoch` 不在新启动路径里探测旧键；运维一条 `RENAME ml2:broker:epoch ml:broker:epoch`（回滚反向）；旧 `ml2:*` 键随 TTL 过期；`session_epoch` 计数器是无 TTL 无害孤儿。

## 5. 测试与验收

- **谓词矩阵（§7:730，全部对真实脚本跑，Redis REQUIRED）**：claim 三分支；CAS 在所有权转移时挪动 owner 集合（旧集合去 sid、新集合进 sid；失败不动）；release 在 lease 缺失 / owner 匹配 / owner 不匹配下（0 时不动任何键）。新测试文件（建议 `cluster_scripts_test.go`，DB 10——避开 11-15 的既有占用）。
- **keyprefix**：`TestKeyPrefixGeneration_Ml2IsolatedFromLegacyMl`（keyprefix_test.go:33）重写为断言**新键全部落在 `ml:` 前缀、不再产生任何 `ml2:` 键**（含 cluster 模式形态与命令总线三前缀）；期望键清单按 §4 的最终形态更新。
- **升级窗口集成**：旧前缀 epoch 键在场（预置 `ml2:broker:epoch`）→ `RENAME` → 新前缀读取 epoch 值不变（不触发 epoch reset 场景断言）；新节点对在场的旧格式键零行为依赖（启动无错）。
- **sim/noop**：三分支与三态释放的内存版用例；noop 返回值断言。
- **docs**：`grep -rn "ml2:" docs/developer docs/protocol.md` 全量更新为新前缀（02-configuration.md 键表、01-architecture.md 键名、04-cluster.md 等）；`docs/design/**` 的裁决叙述不改。
- 门禁命令（Redis 在 127.0.0.1:6379）：`MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/cluster/... ./pkg/redisbroker/... ./internal/runtime/... -count=1`；既有用例除 keyprefix 期望清单外**零改动**；gofmt；`go build ./...` 全绿。

## 6. 非目标

- 调用方切换（注册/订阅/注销改走新脚本）与 `throttledClusterRefresh`/`sessionLeaseTTL` 删除、`resume_window`——S1M-10。
- 节点租约 TTL 20 s、稳定窗口、三段式死亡清理、节点自审、owner 集合随续期刷新——S1M-11。
- presence 成员键模型（无 TTL + 显式移除）与用户索引去成员键——S1M-12。
- offsets HASH 的写入面（detach 写 + interval 刷）与 resume 检查点三值——S1M-13。
- `ClusterSessionLease.ExpiresAt` 字段删除、CAS 签名里 `leaseTTL` 参数清理——S1M-10。
- 自动键迁移（RENAME 探测/执行）——不做，运维步骤 + 文档（§5.3 裁决）。