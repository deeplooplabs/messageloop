# S1M-13 规格 — resume 检查点 `max(S,H,C)`、offsets HASH、恢复三值（含 B1 §7.3）

| 字段 | 值 |
| --- | --- |
| 状态 | 待实施（规格完成；S1M-11 落地后串行派发——contracts/state/cluster_state/node/config/main 同文件） |
| 设计依据 | [百万并发集群设计](../2026-12-26-million-connection-cluster.md) §3.2 快照与偏移（238-243）、resume 检查点（245-263）、键布局（137）、§3.7（`cluster.offset_flush_interval` 默认 60s，0 关闭，:429）、§5.3 控制面阶段（670-676）、§7 单元（731：S/H/C 全组合；733：既有 B1 矩阵保持）、§10 评审点 3（:806）；[delivery-offset-semantics.md](../delivery-offset-semantics.md) §7.3（383-405）、§5.4 缺口 1/2（205-206）、§8.3 恢复与检查点 |
| 依赖 | S1M-10（`f0c6916`：claim/release 脚本、owner 集合、per-ping 刷新删除、`resume_window` 与 Detach 计时全就位；release 脚本已 DEL offsets 键 KEYS[3]）；同文件串行：S1M-11（实施中——**落地后派发本 PR，行号按 11 落地树重锚**） |
| 列车 | R2（1.0 人周；`node.go` 串行链插入 13：03→10→11→**13**→18→22；`hub.go`/`session.go` 链**不动**——03→04→17 保持，本 PR 不改这两个文件的结构面） |

## 1. 问题（行号 = 当前树 `cc4621f`；11 落地后重锚）

- **resume 分支单点恢复点**（`recover.go:351-365`）：快照 `ChannelOffsets[ch]` 命中即作为唯一恢复点（S+1 起回放），缺失即 skip——客户端游标（C）在 resume 时被完全忽略。10 删掉按 ping 持久化后，除订阅变化时写的快照外没有任何逐频道恢复点。
- **恢复回放不落 Hub 检查点**（B1 §5.4 缺口 1，`recover.go:292`）：`lastOffset` 只活在本次结果里，`Subscriber.DeliveredOffset` 不变。
- **gap 下回显位置不保守**（B1 §5.4 缺口 2，`recover.go:310`）：`res.Offset` 直接取 `lastOffset`；`HistoryPage.Gap=true` 且有部分消息写出时，position 可能越过未证明存在的洞。
- **快照无偏移 + 客户端带游标 → 今天 skip**（`recover.go:358-363`，`recoverySkip:405-413` 同门）：语义变化见设计 §10:806——改 `max(S,H,C)`，三者皆缺才 skip。
- **跨毫秒假性 HeadTrimmed**（已立卡；`65c8319` 排障结论）：Redis stream entry ID 的 seq 部分是**每毫秒 AUTO 计数器**（非稠密 seq——稠密 seq 在 `Publication.Seq` 字段）；恢复路径打包 offset = `ms<<20 | autoSeq`，同一频道**跨毫秒**发布使 History 的 `firstRetained > since` 比较产生假性 HeadTrimmed gap（`pkg/redisbroker/history.go` 的保留门；`TestSubscribe_RecoverRedisHistory` 曾约 40% 概率假失败，已用同毫秒钉住测试修复）。修复比较基需改打包格式——不做；随三值化裁决为已知假阳性（§4）。

## 2. offsets HASH（设计 §3.2:238-243、键布局 :137）

- 键 `ml:cluster:session:offsets:{sid}`：HASH `channel → max_written_offset`；TTL 同 snapshot（现行 `defaultClusterSessionSnapshotTTL`）。`sessionOffsetsKey`（`pkg/redisbroker/cluster_directory.go:200`）与 release 脚本 KEYS[3] DEL（`:644-668`）已由 09/10 接好。
- **写入面一（detach 一次）**：`Session.Detach`（`internal/session/session.go:381`）→ 新增 session 侧 Runtime 方法（`internal/session` 的 Runtime 接口 + `fakeRuntime` 同步实现 + `internal/runtime/session_runtime.go` 适配 → Node 实现）→ Node 从 hub `LookupSubscriber` 读 `DeliveredOffset`（与 `clusterSessionSnapshot` 的偏移抽取 `cluster_state.go:517-529` 共用 helper）→ 非零值 HSET + PEXPIRE（0 值频道不写——与快照 `ChannelOffsets` 的省略一致）。写失败**不阻断 Detach**（log warn；H 缺失对 max 公式安全——设计 §3.2:240 的"写一次"是尽力而为）。
- **写入面二（interval 批量）**：Node 侧计时循环：每 `cluster.offset_flush_interval`（默认 60s、**0 只关周期刷盘**，detach 写保留——0 部署的意图是不加周期 Redis 负载，不是删掉唯一持久化点）对自上次刷盘后**偏移有变化**的会话 pipeline HSET + PEXPIRE。变化判定（**形态由 agent 定**，报告说明）：hub 当前值 ≠ 本地已刷值表，或脏集合（内存量级 = 每节点会话数 × 频道数——§1.2 包络 25-33k 连接/节点下为十万条级）；detach 写入后同步更新已刷值表；注销/窗口到期清表项。不变式：60 s 内有新投递的会话必被刷；稳态无投递会话**零命令**；不丢变化。
- 写入源 = `Subscriber.DeliveredOffset`（`hub.go:287-294`——Max Written 语义）。**B1 §7.1 的字段注释澄清随本 PR 落**（不改名）：注释明确它是 confirmed transport write、不是 client ack、不是连续游标。writer 回填时机改造归 S1M-17（B1 §7.2）。
- 目录可选接口（照 09/10/11 的 OPTIONAL + 类型断言模式；接口面 `internal/cluster/contracts.go`/`state.go`，noop 实现落 `internal/runtime/cluster_state.go`，sim 镜像落 `internal/cluster/sim`）：offsets 写入（`WriteSessionOffsets` 或等价形态，签名裁量）；resume 读（§3）。noop 写返回 nil、sim 内存镜像；legacy 回退（目录未实现写入面）= 不写——H 视为缺失，max 公式安全。

## 3. resume 读路径与检查点（§3.2:245-263、§10:806）

- **读**：`resumeRemoteSession`（`cluster_resume.go:33`）的两个前置 GET（`:39` lease、`:64` snapshot）扩展为 lease + snapshot + **offsets HASH** 一次熔合往返（一个 pipeline / RT 内三命令；逐值 nil 语义不变：lease nil → 非远程恢复返回，snapshot nil → 同今天）。可选接口承载（形态由 agent 定，如 `GetSessionResumeState`；noop/sim 直连实现；legacy 回退 = 今天的两个独立 GET、H 缺失）。
  - **PR 表「saga 去前置 GET」的最终裁决（本规格收口）**：订阅变化的去 GET 已由 10 的规格 §3 落地（claim-first + 分类回退单次 GET）；接管 GET 设计 §3.2:179 明文保留（"流程不变"）；本 PR 的读面贡献 = 熔合读把 resume 读从 2 个串行 GET 往返收为 1 个（且顺带带上新增的 H）。
- `ClusterSessionSnapshot`（`internal/cluster/state.go:53-78`）增瞬态字段 `FlushedOffsets map[string]uint64`（`json:"-"`——不进 Redis 持久化；恢复路径专用；11 落地后的树上加）。
- **`recoveryCursor` resume 分支改**（替换 `recover.go:351-365`；`recoverySkip:405-413` 的同门保持一致——skip 谓词同源）：
  - fresh → 从头（不变）。
  - snapshot.BrokerEpoch 与当前两者非空且不等 → epoch reset（不变）。
  - **C 的 cursor.epoch 非空且 ≠ 当前 → epoch reset**（从非 resume 分支 `:379-381` 移植——带旧代际游标的 resume 同样必须整段重放，不允许旧游标切新代际历史）。
  - `checkpoint = max(S, H, C 中存在者)`：S = `snapshot.ChannelOffsets[ch]`（订阅变化时的值）、H = `FlushedOffsets[ch]`（detach/刷盘的值）、C = `sub.Cursor.offset`。
  - **S、H、C 皆缺 → skip**。
  - `since = checkpoint+1`；回显起点 = checkpoint；**不对 C 设上限校验**（§3.2:261：客户端声称的游标只影响它自己，与 fresh 同属自担跳过）。
- 语义变化（§10:806，测试断言随之更新）：快照无偏移（S 缺）但 H 或 C 在 → 现在回放，今天 skip。快照仍是下限（S ≤ 订阅变化时的实际投递）。
- SDK 无变化（重连必带游标——01/06 已落）。

## 4. 恢复三值（B1 §7.3，`delivery-offset-semantics.md:383-405`）

`recoverSubscription`（`recover.go:199-332`）内部区分三值：

| 值 | 来源 |
| --- | --- |
| `preReplayCheckpoint` | 新 `recoveryCursor` 的 checkpoint |
| `lastWritten` | 最后一条 `c.Send` 返回 nil 的 `pub.Offset`（现行循环 `:279-295` 的 lastOffset 更新点即此——Send 失败 break 不推进 ✓） |
| `safeCheckpoint` | 无 gap → `lastWritten`；**gap（含 `HistoryPage.Gap` 与 epoch reset）→ `preReplayCheckpoint`** |

- `RecoverComplete.position`（`finishRecovery:482` 的 `res.Offset`）= `safeCheckpoint`：空批 → `preReplayCheckpoint`（与今天空批回显 cursor 一致）；全批 truncated → `lastWritten`（可分页，不变）；epoch reset → 0/unset（不变）。`lastWritten` 只用于日志与断言。
- **hub 投影合并（B1 §7.2 `MergeMaxWrittenOffset`）不在本 PR**——S1M-17 落地。缺合并的中间态：接管重放结果对 hub `DeliveredOffset` 不可见 → 后续 checkpoint 由 C（SDK 游标）与 H（重放后新投递刷盘）承担（设计 §4:471 的信任游标裁决）；**报告不得把该中间态记为缺陷**。
- **跨毫秒假性 HeadTrimmed 裁决**（B1 §7.3 收口，随本 PR 写进 B1 文档 §7.3/§5.4）：假性 gap 在三值模型下回显 `preReplayCheckpoint`（保守、不跳洞）→ 安全；修复需改打包格式（协议字段不变）→ 不做；`65c8319` 的同毫秒重试夹具保持通过（不视为回归）。

## 5. 配置与接线

- `ClusterConfig` 新键 `offset_flush_interval`（默认 60s、0 关闭周期刷盘；string 解析 + Validate ≥0 + envconfig 清单 + 测试用例——照 10/11 的 `resume_window`/`node_lease_ttl` 形态）。
- **全链路注入**（10/11 的教训——不留「解析不生效」缺口）：`cmd/server/main.go`（`clusterDurationOr` 模式）→ Node 侧 flush 循环启动参数；`cmd/server/main.go` + Node 启动/停止生命周期（Start/Shutdown）**列入文件清单**。
- 指标（§3.8 低基数，**裁量**——agent 定后报告说明）：flush 批大小 histogram（如 `cluster_offset_flush_batch`）或跳过。

## 6. 测试与验收

- 单元（§7:731）：`recoveryCursor` 的 S/H/C 全 **8 组合** × epoch 一致/不一致（含 C 的 epoch 移植分支）；三值矩阵：无 gap × 空批/全批/部分批 → `lastWritten`；gap × 部分批 → `preReplayCheckpoint`（保守回显断言——B1 缺口 2 的测试）；空批回显 = `preReplayCheckpoint`。
- HASH：detach 写一次（0 值省略、PEXPIRE）、interval 批量（变化才写、稳态零命令、detach 后不重写）、TTL 续期、release DEL（既有断言复跑）。
- 既有测试适配面：`TestClient_RemoteResume_ServerOffsetWinsOverClientOffset`（`cluster_offsets_test.go:289`——server offset 优先 cursor → 改 max 语义：S 与 C 同在且 C>S 时回放 C+1 而非 S+1）；`TestClient_RemoteResume_MissingOffsetSkipped`（`:330`——缺 offset skip → 改"S、H、C 皆缺才 skip"）；B1 §8 矩阵的 Snapshot-wins 一例按 §10:806 更新断言（快照缺 + 游标在 → 回放）。
- 集成（Redis REQUIRED）：跨节点 resume 用 H（S 缺、H 在）→ 从 H+1 回放；detach → flush → 再 resume → `max(H,C)+1` 起回放、不重复回放已确认部分；接管后无新发布的二次接管（S 缺、H 缺、C 在）→ 从 C+1。
- 门禁：`MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/runtime/... ./pkg/redisbroker/... ./internal/session/... ./internal/config/... ./cmd/server/... -count=1`；`go build ./...`；gofmt；lint 0；基线复跑（`BenchmarkResumeRemote -benchtime=5x`、`BenchmarkRedisBrokerPublish -benchtime=100x`）。

## 7. 非目标

- `MergeMaxWrittenOffset` Hub 入口与 writer 回填——S1M-17（B1 §7.2）；本 PR 的保守回显已独立安全。
- presence 显式化、用户索引去成员键——S1M-12；resume 限流/快速失败/`takeover_timeout`——S1M-14；排空/命令总线应答长连接——S1M-15。
- 跨毫秒假性 HeadTrimmed 的比较基修复（改打包格式）——不做（§4 裁决）；协议字段不变。
- 快照 `ChannelOffsets` 在接管刷新时的保留/合并（claim 同 fence 刷新以 hub 新态覆盖）——max 公式已容忍（H/C 承担），不另做。
- `TestSubscribe_RecoverRedisHistory` 的同毫秒重试夹具（`65c8319`）——保持原样，不视为要"修掉"的 hack。