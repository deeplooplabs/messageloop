# S1M-20 规格 — 文档收口：配置、集群、部署、协议、README、可观测性

| 字段 | 值 |
| --- | --- |
| 状态 | 待实施（规格完成；**派发须在 S1M-19 验收落地后**——19 的 `cluster.cell_id`/`cluster.cells` 键与 WRONG_CELL 语义是本 PR 的文档对象，行号以 19 落地后 grep 重锚。本规格的缺口清单基于 `73fac23`（22 落地）+ 19 的预计面） |
| 设计依据 | [百万并发集群设计](../2026-12-26-million-connection-cluster.md) :517（PR 表：S1M-20 = 文档——配置、集群、部署、协议、README + 万级房间 policy 推荐块；依赖 09–19，R2 0.4 人周）、:320（部署文档写明：抖动/`retry_after`/Redirect 只对自动重连开启的客户端生效——Go SDK `AutoReconnect` 默认 `false` / TS 默认 `true`）、:367（万级房间的 policy 推荐块部署样例——survey 闸门 256 / presence 快照 cap 256 / 攒批按频道覆盖，落进文档）、:623（M6 发版门禁：「文档一致」）、:698（收口：S1M-20、21）、:717（配置重叠→校验+启动告警——19 已实现，本 PR 文档化） |
| 依赖 | 09–19 全部落地（19 是最后一个代码 PR）；22 的指标注册修复（`73fac23`——两族批量指标在 `/metrics` 已真实可见，本 PR 把它们写进可观测性文档） |
| 列车 | R2 0.4 人周；**纯文档 PR——零代码/零 proto/零测试改动**；文件面：`docs/developer/02-configuration.md`、`docs/developer/04-cluster.md`、`docs/developer/05-observability.md`、`docs/deployment.md`、`docs/protocol.md`、`README.md`——与 19 的代码面（config/envconfig/session/wire/metrics）完全不相交 |

## 1. 问题（缺口清单，行号 = `73fac23`，19 落地后重锚）

文档滞后于 11–22 的全部落地面。逐文件缺口（**已实证**——每条都经 grep 核对，不是估计）：

### 1.1 `docs/developer/02-configuration.md`（699 行，键表四列形态：字段/类型/默认值/说明）

1. **server 节键表缺 `server.broadcast` 块**（:86-213 的键表无一行）——d05917c 落的四键（`max_delay`/`max_messages`/`max_batch_bytes`/`min_subscribers`，窗口 (0,500ms]、`idle_reap` 固定 30s、帧预算门 2×max_batch_bytes≤max_message_size）+ **18 的 `enabled` 默认开语义**（`*bool` nil=开、显式 false=关、`enabled:false` 时 bounds 门跳过——惰性文档值）。README 有节（:197）而 02 全缺。
2. **缺 `server.presence_batching` 三键**（22：`max_delay`∈(0,1s] 默认 100ms / `max_events`≥2 默认 64 / `max_batch_bytes`≥1KiB 默认 16KiB；`IdleReap` 固定 30s；Validate 膨胀门 2×max_batch_bytes≤EffectiveMaxMessageSize；**整块 nil=不构造 batcher（默认关——与 broadcast 的默认开相反**，文档必须写明这个镜像差异）；频道 policy `presence_batching` 覆盖（nil 继承））。
3. **缺 `server.shutdown.drain_window`**（15：默认 10s；Validate 约束 `drain_window + 10s ≤ ProcessShutdownBudget 30s`；排空语义见部署文档面）。
4. **limits 表缺准入三键**（14：`max_connections`（总数上限→拒路径）/ `max_connects_per_second`（令牌桶 1000/s）/ `max_pending_connections`（5000，**pointer 键——省略与显式 0 语义不同**）；拒包帧序 Redirect→3515；`ServerBusyError.RetryAfter`）。
5. **cluster 节键表只有 4 键**（:393-421：enabled/node_id/backend/hmac_key×2）——`ClusterConfig` 实有 16 键 + 19 的 2 键：缺 `resume_window`、`node_lease_ttl`、`membership_interval`、`reconcile_interval`、`presence_grace`、`offset_flush_interval`（13）、`projection_flush_interval`（18，默认 1s，0=禁用逃生口）、`leave_rate`（11）、`takeover_timeout`（14，默认 2s，注入命令总线 per-type 预算表——Takeover/ReactivateLease 族专属，其他类型 5s 默认）、`max_concurrent_resumes`（14，默认 2000，覆盖 lease 读→恢复完成）、`resume_replay_rate`（14，默认 50k/s 节点级重放预算）+ 19 的 `cell_id`（默认 `default`）与 `cells` 条目（`{cell_id, namespaces: [glob], endpoints: {websocket, grpc, quic, kcp}}`；Validate 两两 glob 重叠拒绝 + 条目内 cell_id 重复/空拒绝；**本 Cell 缺席条目→启动告警非拒绝**）。
6. **Validate 规则节**（:37-57，现编到 14）缺新规则的编号行：22 膨胀门、15 drain_window 约束、14 准入键语义（尤其 pointer 键的省略≠显式 0）、19 cells 重叠拒绝——**按 config.go `Validate()` 的实际顺序**补编号（agent 重排核对，既有行不改写）。
7. **环境变量白名单节**（:13-21）的键清单过期：白名单现含 `server.broadcast.enabled`、`server.presence_batching.*`×3、`server.shutdown.drain_window`、`server.limits.max_connections`/`max_pending_connections`/`max_connects_per_second`（envconfig.go `envConfigKeys` 权威）。

### 1.2 `docs/developer/04-cluster.md`（422 行，§1-9）

1. **§2.2「共五个字段」过期**——补全 16+2 键表（同 02 cluster 节，两处保持一致的事实来源；02 是键表、04 是语义段——按各自既有风格写，不复制表格）。
2. **缺新机制文档**（落位 agent 定形，建议节号供参考）：14（准入与接管超时预算——`takeover_timeout` 注入命令总线、dead-owner 快失败 3515+`retry_after`（剩余<TTL/2→剩余+1s 否则 2s）、恢复槽位与重放预算）；15（**排空协议**——BeginDrain/Draining 原子位、HealthHandler 503 `draining`、每会话 DRAIN Redirect（`retry_after`∈[0,drain_window) 均匀）+ 3516 → 等待窗口+grace → `DrainAll(3516)` 兜底 → 集群关停；**命令总线稳定应答链**——`cmd:reply:{sender_incarnation}` 单订阅、断链→在途 UNKNOWN、HMAC 门 P1-9 非终态丢弃；**auth cache**——成功才缓存、sha256(token) hex 键、LRU 100k 惰性过期）；18（**投影脏集批刷**——`markProjectionDirty` 净增量累积、1s 默认间隔、Shutdown 有界排空、修复器吸收脏集、锁序 subLock→projectionMu）；11（三阶段死亡清理——§9.2 现状 agent 核查）；13（offsets hash / 恢复窗口——§8 现状 agent 核查）；19（**Cell 拓扑**——§1 概述扩展或新节：Cell 定义、不变量「一个命名空间恰好属于一个 Cell」、连接路由与 resume 路由两条检查点、Server API 不变、proxy/registry 随 Cell 隔离的现状结论）。
3. **§3.4 节点间命令路由**：15 的应答链路是否入此节——agent 定形。

### 1.3 `docs/deployment.md`（356 行）

1. **Graceful Shutdown 节**（:308-316）：排空四步（503 `draining` → DRAIN Redirect 均匀 `retry_after` + 3516 → 窗口+grace → DrainAll 3516 兜底）、`drain_window` 键、`ProcessShutdownBudget 30s` 单源、**「Shutdown 内部 DrainAll 从 3503 收窄为 3516」**。
2. **Resource Limits 节**（:158-172）：准入三键（连建令牌桶 / pending 上限 / 总连接上限）+ ServerBusyRedirect/retry_after 客户端行为。
3. **自动重连注记**（设计 :320 指令）：抖动、`retry_after`、Redirect 端点拨转只对自动重连开启的客户端生效——Go SDK `AutoReconnect` 默认 `false`、TS 默认 `true`——**部署文档必须写明**（落位 agent 定形：Resource Limits 或 Graceful Shutdown 节内注记）。
4. **万级房间 policy 推荐块**（设计 :367 样例）：`max_survey_subscribers: 256`（survey 闸门拒万级频道）、`presence_snapshot_limit: 256`（presence 快照 cap）、`batching: true`（攒批按频道覆盖）——YAML 样例块 + 一句治理原则（**治理走 channel policy，不加自适应代码**）。
5. **Cell 部署样例**：`cluster.cells` 条目样例（glob 命名空间 + 每传输端点）、多 Cell 形态（100 万 ≈ 3-4 Cell）、WRONG_CELL Redirect 拨转语义。
6. **Docker/Production Checklist**：环境变量键面更新（新白名单键）。

### 1.4 `docs/protocol.md`（601 行）

1. **OutboundMessage 信封表**（:78-100）缺 **`redirect`** 行（Redirect 消息——proto 已落：`reason` 枚举 DRAIN=1/WRONG_CELL=2/SERVER_BUSY（号位 agent 从 proto 权威核对）、`endpoint`、`retry_after_ms`；**帧序契约：Redirect 帧先于断连码**——3515/3516 前发 Redirect；客户端行为：`allowRedirect` 端点拨转 / 遵循 `retry_after_ms`）。
2. 同表缺 **`presence_batch`** 行（22——PresenceBatch 消息：一帧多事件、**帧内按 occupancy gen 排序**、与单事件帧语义等价（每事件独立走 OnPresence）、batching 对应用透明、GapNotice 不攒）。
3. **Connect 节**（:102-141）：`cell_id` 字段（8——回带被恢复会话的 `Connected.cell_id`；全新连接不带）+ 准入拒绝路径（SERVER_BUSY Redirect + 3515 + `retry_after`）。
4. **Connected**：`cell_id` 回带（6——本 Cell id，缺省 `default`）。
5. **Session Resumption**（:156-183）：跨 Cell resume → WRONG_CELL Redirect + 3516 + endpoint 拨转；同 Cell/不回带/无条目 → 正常 resume。
6. **3503 行语义核查**（:547）：15 之后 Shutdown 的排空路径收窄为 3516——3503 是否仍有实际触发点（grep `internal/wire` 与 session 层——`DisconnectForceNoReconnect` 的使用面）——按实况改写该行描述（保留与否（保留定义）标注——与 05 的 §5 表同步）。
7. **Error Codes 节**（:497+）：`SERVER_BUSY`/`WRONG_CELL` 相关错误码如果服务端有返回路径——agent 核查补行。

### 1.5 `README.md`（424 行）

1. **Broadcast Batching 节（:197-216）现文案错误**（18 的真实行为变化）：「Omitting `server.broadcast` disables batching entirely」——**18 后 omitting=默认开**（nil=开，显式 `enabled: false` 才关）；整节按 18 后语义重写（含 `enabled` 键与惰性文档值注记）。
2. **presence batching 节**（新增，照 broadcast 节形态——精简版：默认关 + 三键 + 透明性）。
3. **Configuration Overview**（:159-171）：新键族提点（broadcast.enabled 默认开 / presence_batching 默认关 / shutdown.drain_window / limits 准入三键 / cluster cells）。
4. **Enable The Distributed Control Plane**（:129-158）：Cell 样例提点（19——agent 定形，最小样例或不加）。
5. **Protocol Capabilities/Limits And Authorizer**（:172-196）：准入/排空/WRONG_CELL 提点（agent 核查现状后定形）。

### 1.6 `docs/developer/05-observability.md`（第六面——M6「文档一致」门禁覆盖）

1. **§5 断连码参考表缺 3515/3516 两行**（表止于 3514）——补行（3515 ServerBusy：准入拒绝，遵循 Redirect `retry_after_ms`；3516 ServerDraining：排空或错误 Cell，遵循 `retry_after_ms`）+ 3503 触发点核查与 protocol.md :547 同步。
2. **§3 指标族**：新族入表——以 `internal/metrics/metrics.go` 的 `Metrics` 结构为**权威清单**（47+ 字段）核对 05 现表，补 S1M 新族：`broadcast_batch_*`×4 + `presence_batch_*`×2（触发标签 window/size/bytes/shutdown；**两族刚在 `73fac23` 补进 MustRegister**——此前构造未注册从未上过 `/metrics`）、`redirects_sent_total{reason}`（drain/server_busy/wrong_cell）、`auth_cache_hits/misses_total`、recovery 族、`live_gap_notice_total`、`live_drop/reorder/degraded_channels`、`occupancy_gen_discard_total`、`bind_fenced/bind_refresh_fail`、`evict_lag`、`session_dual_activation_seconds`、`server_api_*`、`survey_client_total`、集群命令族、投影修复族、presence failures——**只补缺，不重审既有族**。
3. **「服务端只有 3511 一个按码断连指标」注记**（§5 尾）：现况核查（是否仍真——是则保留）。
4. **§6.1 关键告警项**：准入（`max_pending_connections` 顶格 + 3515 速率）与反压（`broadcast_batch_backpressure_total` 持续增长）的建议告警——agent 定形（README 已有一句反压告警——避免重复，可引用）。

## 2. 事实核查纪律（本 PR 的核心验收面）

- **每一句新文档必须锚定源码**：键名/默认值/bounds 以 `internal/config/config.go` 为权威；env 键以 `cmd/server/envconfig.go` 的 `envConfigKeys` 为权威；指标名/标签/help 以 `internal/metrics/metrics.go` 为权威；断连码以 `internal/wire/disconnect.go` 为权威；协议字段号以 `proto/messageloop/client/v2/service.proto` 为权威；Redirect 帧序/拨转行为以 `internal/wire/redirect.go` + `internal/session` 发送点为权威；排空四步以 15 的实现为权威。
- **不确定处 grep 源码**，不猜、不照抄规格书的行号（本规格行号基于 `73fac23`，19 落地后全部重锚——**规格行号仅作起点参考，文档内容以重锚后源码为准**）。
- **内嵌 YAML 样例块**：每块跑一遍解析自证（yq 或 python yaml）——键名必须真实存在于 config.go。
- 04-cluster 与 02-configuration 两处 cluster 键描述**事实一致**（同一键两处不矛盾；措辞可不同）。

## 3. 硬性约束

- **纯文档 PR**：零代码、零 proto、零测试文件改动；`go.mod` 不动。例外清单：无。
- 只改六份文档 + 必要的新增文档文件（预计零新增——全部在既有文件内扩展）。
- **不碰用户在途文件**：`docs/design/README.md` 与 `docs/design/2026-12-26-protocol-release-review.md`（注意：本 PR 改的是**仓库根 README.md**，不是 docs/design/README.md——勿混淆）。
- 不动 `docs/design/tasks/` 下的规格文件与 `docs/design/2026-12-26-million-connection-cluster.md`。
- 结构纪律：每份文档保持既有节结构与表格列形态（02 键表四列、05 断连码六列、protocol 两列/四列表格）；不重排无关节；不改写既有正确内容（只增新键/新行/新节 + 修正实证的旧文案错误——README:197 的「Omitting disables」与 02/04 的「共五个字段」属此类）。
- 不要 `git commit` / `git push`；改动留在工作树。
- gofmt 不适用（无代码）；但如果 agent 出任何 .go 文件即违规。

## 4. 测试与验收

1. **测试命令照跑**（零代码影响的回归自证）：`go build ./...` + 五树 suite + `-race` 三包复跑 + 双基线 + `cd sdks/go && go test ./...`（结果应与 19 落地基线全同——文档 PR 不改任何行为；命令形态照 [S1M-19 规格](s1m-19-cell-routing.md) §5）。
2. **YAML 样例自证**：文档内嵌的每块 yaml 样例过解析器（yq/python）——键名逐个对 config.go 字段表。
3. **主 agent 验收面**：逐键/逐指标/逐码源码锚定抽查（六份文档全部新增行抽样 ≥ 30% 直接对源码核对）；两处 cluster 键表一致性；README 旧文案错误修正的实证（18 的 `enabled` nil 语义）。
4. **DB**：零新测试——零取号。

## 5. 非目标

- 21 号压测与长稳（全场景 + 万人房间专项 350k→1M + 24h 长稳——报告落 `docs/testing/`）。
- SDK 文档（07/08）的 presence-batching 注记（batching 对应用透明——agent 核查后默认不动；若判定 OnPresence 节需要一句说明，报告即可）。
- ROADMAP / CLAUDE / AGENTS.md 更新（agent 核查——若键面变化涉及则报告，默认不动）。
- 既有文档内容的全面重审（只补 S1M 缺口 + 修实证旧错；不重排不重写不重译）。
- 指标文档全集重审（只补新族；既有族的描述不动）。
- `docs/design/` 内任何文件（设计文档冻结——收口属本规格，不属 agent）。
- 06-development（构建命令面无变化）。