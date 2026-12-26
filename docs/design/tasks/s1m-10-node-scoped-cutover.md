# S1M-10 规格 — 注册/订阅/注销切换、删每 ping 刷新、无 TTL 租约、resume_window

| 字段 | 值 |
| --- | --- |
| 状态 | 实施（2026-12-26 派发） |
| 设计依据 | [百万并发集群设计](../2026-12-26-million-connection-cluster.md) §3.2 生命周期（146-197：注册/订阅变化/刷新/接管/注销/detached 保留期）与键布局 lease 行（135）、§2.1 #1/#4（每连接稳态 Redis 负载）、§7 单元行（730） |
| 依赖 | S1M-09（`103200d` 已提交：claim/CAS-owner/release 三脚本与三后端就位，`SessionStateClaimer`/`SessionStateReleaser` 可选接口、owner 集合键、`ml:` 前缀） |
| 列车 | R2（1.2 人周；`node.go` 串行链 03→10→11→12→18→22 的根，`session/client.go` 链 04→10→14→19 的第二环） |

## 1. 问题（行号均为当前树）

- **注册**：`AddClient`（`node.go:488-500`）→ `syncClusterSessionState`（`cluster_state.go:214-280`）的前置 GET（`:223`）+ CAS(nil) 两步（`:232`）——claim 脚本一个往返已就位（09）但无人调用。
- **订阅变化**：saga 的 `cluster.session` 步（`node.go:567-581`）同样走前置 GET + CAS；设计裁决（§3.2 订阅变化）：**直接用本地已采纳的 `(node, incarnation, lease_version)` 作为 expected，不再先 GET**；CAS 失败回退一次 GET 定因。
- **每条 ping 刷新**：`handlePing`/`handlePong`（`client.go:1483-1510`）→ `throttledClusterRefresh`（`:1512-1538`）→ `refreshPresence`（`:1922-1956`）+ `SyncClusterSessionState`——稳态每连接每 30s 2-3 个 Redis 往返（§2.1 #1/#4），全删。
- **detached 保留期**：今天隐式 = `sessionLeaseTTL`（`node.go:948-969`：`max(30s, 2×idle, 3×ping, idle+20s)`，耦合心跳配置）→ 改显式 `cluster.resume_window`（默认 10m，与心跳无关）。
- **租约 JSON 的 `expires_at`**（`state.go:41` 字段 + `cluster_state.go:370` 构造）——无 TTL 后删除。
- **注销**：`deleteClusterSessionState`（`cluster_state.go:301-342`：GET + owner 前置检查 + `DeleteSessionLeaseIfOwner` + `DeleteSessionSnapshot`）→ `ReleaseSessionState`（09 已就位）一个往返。

## 2. 注册切换（claim）

- `syncClusterSessionState` 的 `current == nil` 分支（`:231-244`）→ `SessionStateClaimer` 类型断言 → `ClaimSessionState(ctx, lease, snapshot, snapshotTTL)`（1 往返；用户索引条目随脚本 pipeline——09 的 claim 已带成员键 + 集合 SADD）。断言不成立（fake）→ 保留 CAS(nil) 旧路。
- `claimed=true` → `client.AdoptLeaseVersion(返回的 epoch)`；`claimed=false` → `BindFencedTotal` + `ErrSessionFenced`（现 :236-240 语义不变）。
- 调用方（`AddClient` :492、saga `:567-581`、connect 路径 `client.go:622` 经 `SyncClusterSessionState`）签名不变。

## 3. 订阅变化切换（去前置 GET）

- `syncClusterSessionState` 整体重写（`:219-279`）：
  1. 删除前置 GET（`:223`）——注册与刷新都不再先读。
  2. 刷新路径：直接以本地已采纳的 `desired`（含本地 `LeaseVersion`）为 expected 调 `compareAndSwapSessionState`（`:290-299` 包装不变——原子扩展断言 + 两步回退保留）。
  3. CAS 失败（ok=false）→ 回退**一次** GET 定因：`current == nil` → 走 §2 的 claim 重入；`current.IncarnationID != 本 incarnation`（或版本 > 本地）→ `BindRefreshFailTotal` + `ErrSessionFenced`（3502 路径，`:246-266` 的语义并过来）。
  4. same-fence 刷新语义不变（09 脚本的 same_fence 分支）。
- 谓词、epoch 分配、返回值全部不变（09 脚本内已裁决）。

## 4. 每条 ping 刷新删除

- `handlePing`（`client.go:1483-1497`）与 `handlePong`（`:1505-1510`）：删 `throttledClusterRefresh()` 调用（`:1485`/`:1508`）——保留 `ResetActivity()` 与 pong 回复。
- 删除 `throttledClusterRefresh`（`:1512-1538`）、`refreshPresence`（`:1922-1956`）、`pingClusterRefreshInterval` 常量（若仅此用）、`lastClusterSyncNano` 字段与 `SetLastClusterSyncNanoForTest`（若仅 throttle 用——含测试机械适配）。
- **保留** `SyncClusterSessionState`（`session/runtime.go:143`、`session_runtime.go:123`、connect/attach 路径调用 `client.go:622`）——只有 per-ping 触发死。
- fenced 发现三途径（设计 §3.2 刷新段）：注册/订阅的 CAS 谓词（本 PR）、Evict 命令（已有，至少一次投递）、节点自审（S1M-11——非目标）。
- **interim 说明**：presence 成员键（TTL 60s）随本 PR 失去 ping 续期、到期清空——presence 显式化在 S1M-12 同批收口，R2 整体替换发布前不单独上线（设计 §8 无兼容约束）。

## 5. 注销切换（release）

- `deleteClusterSessionState`（`cluster_state.go:301-342`）→ `SessionStateReleaser` 断言 → `ReleaseSessionState(ctx, sessionID, 本节点 (node,inc) 投影, namespace, userID)`（1 往返；lease/snapshot/offsets 删除 + owner 集合 + 用户集合 SREM 全在脚本内）。断言不成立（fake）→ 保留旧路径整体。
- 调用方 `session_runtime.go:128` 签名不变；`:316-320` 的 ExpiresAt 检查随字段删除一并清理。

## 6. 无 TTL 租约 + `resume_window`

- `ClusterSessionLease.ExpiresAt`（`state.go:41`）字段删除；`clusterSessionLease`（`cluster_state.go:351-372`）删 `:370` 行；全仓 grep `ExpiresAt` 的构造/断言处逐一清理（`phase_a_ownership_test.go` 等 09 已适配过的用例做第二轮机械适配——「租约终结门」表述改为 release/删除语义，epoch 单调性断言保持）。
- `sessionLeaseTTL`（`node.go:948-969`）删除；`heartbeatIdleAndPing`（`:971+`）若仍有别用（idle/ping 读取）保留本体。
- CAS 调用的 `sessionLeaseTTL()` 实参处（`cluster_state.go:292/:294`）→ 传 0（接口签名保留——09 已裁决 leaseTTL 被忽略）。
- config：`ClusterConfig` 增加 `ResumeWindow`（yaml `cluster.resume_window`，默认 10m；Validate：非负；0 = 依现状语义禁用 detached 保留——设计未定义 0 语义，实现裁量为「0 = detached 会话不保留、Detach 即注销」并在报告说明）+ `cmd/server/envconfig.go` 允许清单 + 两包测试用例（默认/env 覆盖/YAML 键名/负值拒绝）。
- **detached 计时**：`SessionDetached`（`session.go:22-31`、状态转移 `:203`）的会话从 Detach 起计时 `resume_window`，到期执行注销（release + hub 摘除）。计时挂点由实现者依现行 Detach/心跳机制选定（`heartbeat.go` 的会话循环或 Detach 转移处起计时），报告说明；窗口内同节点 resume（reattach）与跨节点 takeover 语义不变（接管命令 Evict 旧 attachment 照旧）。

## 7. 测试与验收

- 既有测试适配面（全部机械/语义等价迁移）：`throttledClusterRefresh`/`refreshPresence` 相关用例（grep 两名 + `lastClusterSyncNano`）；`ExpiresAt` 构造处；phase_a 的「租约终结门」二轮适配（09 已把过期门改 release，10 只改表述与字段删除）；`sessionLeaseTTL` 引用。
- 新增断言：
  - 注册 claim 路径 1 往返（owner 集合 + 用户集合成员可见；AdoptLeaseVersion 生效）。
  - 刷新路径无前置 GET——CAS 直用本地 expected；CAS 失败回退 GET 三种定因（nil→claim 重入 / 异主→fenced / 版本超前→fenced）。
  - 注销 release 路径：owner 集合与用户集合成员随 lease/snapshot 一起消失（09 的谓词矩阵在脚本级，10 断言的是调用方语义打通）。
  - `resume_window` 到期：短窗口（配置注入）+ Detach + 到期断言 cluster state 已删、hub 已摘；窗口内 resume/接管回归不破。
  - ping 后零集群刷新：ping/pong 处理后 lease 的 `LastActivityAt` 之外的集群态不变（简化断言：`SyncClusterSessionState` 不因 ping 被调——或直接断言 throttled 路径已删）。
- 门禁：`MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/cluster/... ./pkg/redisbroker/... ./internal/runtime/... ./internal/session/... ./internal/config/... ./cmd/server/... -count=1`；`go build ./...`；gofmt；golangci-lint 0 issues。
- 基线复跑：`BenchmarkResumeRemote` 与 `BenchmarkRedisBrokerPublish` 不回退（bench 命令同 07 冒烟）。

## 8. 非目标

- 节点租约 TTL 20s、稳定窗口、三段式死亡清理、节点自审（含 owner 集合随续期刷新）——S1M-11。
- presence 显式化（成员键模型）与用户索引去成员键——S1M-12（本 PR 的 interim presence 退化见 §4）。
- offsets HASH 写入面（detach 写 + interval 刷）与 resume 检查点三值——S1M-13（snapshot 的 ChannelOffsets 组装不动）。
- 跨毫秒假性 HeadTrimmed 的恢复语义——S1M-13/B1（已立卡）。
- 准入控制、resume 限流、takeover 超时——S1M-14。
- claim/release 提升为基接口方法（fake 同步）——不做（断言 + 回退足够）。
- `sdks/`、`internal/wire/`、`internal/proxy/`——零改动。