# S1M-12 规格 — presence 显式化、用户索引去成员键

| 字段 | 值 |
| --- | --- |
| 状态 | 待实施（规格完成，立即可派发——11 已落地提供存活视图，13/16 已落地无文件冲突） |
| 设计依据 | [百万并发集群设计](../2026-12-26-million-connection-cluster.md) §3.2 Presence（226-232）、用户索引（139、236）、键布局（140：presence 成员键 + 频道集合，成员记录带 `node_id`/`incarnation_id`、无 TTL、显式移除 + 死亡清理 + 读修复）、§8 不做（811：presence 成员 TTL 60s → 无 TTL + owner 存活过滤——§10 语义变化 #8）、§2.1 #2/#18（ping 触发 presence 续期的命令来源） |
| 依赖 | S1M-11（`0ca6d84`：三段式清理 phase 2 的 presence 扫荡用 `presenceRemoveScript`——本 PR 后仍是唯一显式移除路径；成员扫描维护存活 incarnation 视图）、S1M-10（claim/release 维护用户索引集合条目——本 PR 只删成员键写入面） |
| 列车 | R2（0.8 人周；文件面：`pkg/redisbroker/presence_redis.go` 独占 + `internal/occupancy/presence.go` + `cluster_directory.go` 用户索引段 + sim/noop + node.go presence 路径 + config/options——16 已落地无冲突） |

## 1. 问题（行号 = 当前树 `56b9214`）

- **成员 TTL 60s 是 presence 的唯一清理路径**：`Add`（`presence_redis.go:94-105`）每次写成员键（`member:`，PX=60s）+ `SAdd` 频道集合（`idx:`，同 TTL）；10 已删每 ping 续期 → 长连接的 presence 全靠订阅变化时的 Add 重写维持——中间没有恢复点的会话 60s 后蒸发，`Get`（`:120-133`）把蒸发成员当 ghost 剪掉并合成 leave（`synLeaveHook`）。稳态成本与语义都不对：成员该由**节点存活**派生，不是键 TTL。
- **owner 不可见**：`PresenceInfo`（`internal/occupancy/presence.go:15-21`）无 `node_id`/`incarnation_id`——presence 读无法过滤已死节点的成员。
- **用户索引成员键冗余**：claim 管道在 `cluster_directory.go:639` 仍写逐会话成员键（`userMemberKey` :190-194，带 TTL）+ `SADD` 集合；3 的 `MGET` 展开读的是租约——成员键已无读方。

## 2. presence 显式化（设计 §3.2:226-232）

- **Add（订阅、恢复时）**：`SET` 成员**无 TTL**，JSON 携带 `node_id`/`incarnation_id`（`PresenceInfo` + 两字段，`json:"omitempty"`——旧键无字段仍可解码，过滤退化为不过滤）；`SADD` 频道集合；索引键不再 `Expire`（集合随成员清空由 `presenceRemoveScript` 摘除）。不再续期——键位上已无 TTL 可续。
- **Remove**：沿用 `presenceRemoveScript`（`:78-89`）——显式移除（订阅退订/断开/三段式 phase 2 扫荡）保持唯一移除路径，不变。
- **读（Get / PresenceSnapshot，node.go:1922）**：过滤成员的 owner incarnation **不在存活视图**内的成员；对被过滤成员做**读修复**（owner 死亡：移除（`presenceRemoveScript`）+ 合成 leave（`synLeaveHook`→`onSyntheticLeave`，gen 序））——合成 leave 的扇出路径照旧，触发源从「TTL 蒸发」换成「owner 死亡」。
- **存活视图**：成员扫描维护的存活 incarnation 集合（repairer `alive map[nodeIncarnation]`，`cluster_repair.go:191/:594-600`）+ **结论性操作前的直接 GET 复核**（`GetNodeLease` 复核，与 `confirmDeparture` 同模式——视图 lag 时结论前复核，防误判）。视图与复核的挂点（presence store 如何拿到存活视图与目录句柄）——**形态由 agent 定**（注入接口 / 回调 / runtime 侧包装），报告说明；不变式：读修复只发生在「存活视图说死 + 复核确认死（或视图复核双死）」之后，owner 存活成员永不被剪。
- **TTL 蒸发 ghost leave 路径退役**：`Get` 的蒸发剪枝分支（成员键 miss→ghost）删除——无 TTL 后不存在该路径；`SetSyntheticLeaveHook` 保留（读修复仍用）。

## 3. 用户索引去成员键（设计 §3.2:139、:236）

- `AddUserSession`（`cluster_directory.go:989`）只 `SADD`（`claim` 管道 `:639` 的成员键 `Set` 删除——管道其余不变）。
- `userMemberKey`（:190-194）与读侧成员键路径废弃：`ListUserSessions`（集合）→ `GetSessionLeases` MGET 展开的链路已在；`ExpandUserSessions` 的 owner 存活过滤按集合条目逐个复核（结论性操作前 GET 复核同 §2 模式）。
- 旧 `ml:{prefix}:user:member:*` 键带 TTL 自行过期，不迁移（无兼容要求）。

## 4. 实现、配置与接线

- `pkg/redisbroker/presence_redis.go`：Add 去 PX、owner 字段；Get 过滤 + 读修复；蒸发剪枝删除。`Options.PresenceTTL`/`defaultPresenceTTL`（`options.go:50/:92/:127`）废弃删除（无 config 键——`NewOptions` 注入路径一并清）；`Add` 签名的 TTL 语义注释更新。
- `internal/occupancy/presence.go`：`PresenceInfo` + `NodeID`/`IncarnationID`；`memoryPresenceStore` 无 TTL 无需改动（同进程视图天然一致——读修复路径同构保留）。
- `internal/runtime/node.go`：presence 路径（`PresenceJoin`/`SetPresenceForSession` 等）传 owner 字段（`ClusterNodeID()`/`ClusterIncarnationID()`）；非集群模式（standalone）owner 为空——过滤退化为不过滤（同进程语义正确）。
- `internal/cluster/sim/` + noop：presence 存活的镜像面（若 sim 有 presence 模型）与用户索引镜像同步；死亡清理 phase 2 在新模型复跑（成员无 TTL 后 phase 2 仍是显式扫除——断言不变）。
- `cmd/server/main.go`：presence store 与存活视图的接线（若需要注入）——**列入文件清单**（10/11 的教训：全链路生效，不留解析缺口）。

## 5. 测试与验收

- 单元：Add 无 TTL（键无 PX、owner 字段落键、索引不再 Expire）；Get 过滤（owner 活→返回；视图说死+复核确认死→读修复移除+合成 leave；视图 lag+复核活→**不剪**——复核否决视图）；Remove 不变（脚本复跑）。
- 用户索引：Add 只 SADD（成员键零写入）；ExpandUserSessions 过滤 owner 死条目 + 复核模式；3 的 MGET 展开用例保持通过。
- 集成（Redis REQUIRED，新 DB 取 0-7 未占段——**4 已被 16 占用（`l16.` 前缀），报告取号**）：真节点死亡（kill）→ 存活视图更新 → 该节点 presence 成员在下次读被过滤+读修复（合成 leave 断言：`onSyntheticLeave` 的 gen 序、频道事件链）→ 无孤儿成员残留；复活场景（视图 lag、节点实际活）→ 复核拒绝误剪。
- 既有测试适配面：presence TTL 续期用例（Add 的 PX 断言——改无 PX + owner 字段断言）；蒸发 ghost 用例（TTL 过期→ghost——**删除或改写为 owner 死亡路径**，断言属性转移到读修复）；`memoryPresenceStore` 的 owner 空退化。
- 门禁：`MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./pkg/redisbroker/... ./internal/occupancy/... ./internal/runtime/... ./internal/session/... ./internal/config/... ./cmd/server/... -count=1`；`go build ./...`；gofmt；lint 0；**`-race` 全包复跑（redisbroker + runtime + session——验收电池门禁）**；基线复跑（`BenchmarkRedisBrokerPublish -benchtime=100x`、`BenchmarkResumeRemote -benchtime=5x`）。

## 6. 非目标

- presence 攒批（`presence_batch` 帧、batcher 四件套）——S1M-22（协议臂在 05，SDK 解析在 06 之后）。
- `fanOutToRecipients` 非阻塞化——S1M-17；`lastApplied` 会话级化——18。
- 修复 TTL 蒸发跨毫秒假性 HeadTrimmed 之类恢复语义——13 范畴。
- 成员键的批量回收脚本（旧键 TTL 自过期）；`presenceRemoveScript` 的谓词扩展（owner 字段不在键名上，无需脚本化过滤——读侧 Go 层过滤）。
- `cluster.presence_grace`/三段式 phase 2 的参数——11 已落，零改动。