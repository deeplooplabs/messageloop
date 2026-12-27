# S1M-21 规格 — 全部场景压测与长稳（含 08 号基线标定的并入）

| 字段 | 值 |
| --- | --- |
| 状态 | 待实施（规格完成；**派发须在 S1M-20 验收落地后**——20 是「文档一致」基线，本 PR 的战役报告与 runbook 引用最终文档；行号以 20 落地后 grep 重锚。本规格的 loadgen 现状基于 `1432ee2`） |
| 设计依据 | [百万并发集群设计](../2026-12-26-million-connection-cluster.md) §7 全节（:726-764——单元/仿真/集成/压测七场景矩阵/混沌/传输范围）、§1.2 容量包络（:21-39——**「没有任何压测数据…由 S1M-08 校准」+ M0 门禁「包络被实测数字回填或修正」**）、§5 里程碑表（:618-623——M2-M5 门禁在 **35 万连接（10 节点×3.5 万）**、M6 门禁 **100 万全部场景（含万人房间专项）+ 24 h 长稳 + 文档一致**）、PR 表 :517-518（S1M-21 = 全部场景压测与长稳，依赖全部，0.8 人周，门禁）、:533（依赖图 P07→P08）、:662（07/08 的证据段）、:717-718（整体替换升级的风险行——预发环境用 loadgen 演练）、[S1M-07 规格](s1m-07-loadgen.md) :76（「不执行 §7 场景矩阵——S1M-08 / S1M-21」——矩阵执行归本 PR） |
| 依赖 | 07（harness——`fce88c4`：12 旗标 + JSON 报告面已落）、09-19、22 全部落地；20（文档一致基线——先落）。**08 号（基线报告与包络校准）从未落地**（无提交、无规格文件）——其职责（标定阶梯 + §1.2 包络实测回填）**并入本 PR**（见 §2c） |
| 列车 | 0.8 人周门禁；文件面：`cmd/loadgen/{main.go,README.md,loadgen_test.go}` + 新增 loadgen 文件（presence 断言/指标抓取/checkpoint——agent 定形拆分）+ `docs/testing/s1m-21-*.md` 战役报告（+ .log 伴随）+ 战役/runbook 脚本（agent 定形落点）——**与 20 的六文档面零重叠**，仍串行（报告引用最终文档） |

## 1. 问题（缺口清单，现状基于 `1432ee2` 的 cmd/loadgen 实读）

1. **§7 压测矩阵七场景，loadgen 现有旗标只直接覆盖两类**：
   - **稳态**（conns/ramp/pub-rate/duration 组合 ✓ 任意规模可跑）；**万人房间 presence=off**（conns=10k/room-size=10k/pub-rate=200/ramp=60s 涌入形态 ✓ 可组合）。
   - **缺五面**：节点 kill（进程级死亡 + resume p99 捕获——`-churn` 是 Server API 温和断开，不是节点死亡；断连码/重连/resume 延迟直方图已有，缺故障事件标记与全断风暴下的时段划分）；Redis 故障转移（断连码分布断言「零误判」+ 服务端孤儿核查——缺 Redis 中断编排与观测）；滚动发布（排空 → 3516 + DRAIN Redirect `retry_after` → SDK 自动重连——缺排空事件编排与「零 3503」断言口径）；**presence 专项**（万人涌入 + 攒批：SDK `OnPresence` 在 loadgen **零接线**——帧率断言「单节点帧率 ≤ 本地订阅者×10/s」是服务端指标——loadgen **无 /metrics 抓取面**；批内 gen 序（客户端 OnPresence 的 gen 单调可断言）与「本人不收自己的 join」（事件 SessionId 与自 SessionID 比对——可断言）完全缺席）；**24 h 长稳**（`-duration` 存在，但报告是终局一次性渲染——中途崩溃即全丢，缺周期性 checkpoint 与渐进报告行）。
   - **多节点战役**：`-endpoint` 是单值——集群战役的客户端分派（10 节点×3.5 万）需要 LB/DNS 端点或多端点分派——形态 agent 定形（最小：文档化「LB 端点跑法」+ 单端点多实例并行跑法；最大：`-endpoints` 多值键——按面大小定形并报告）。
2. **服务端指标门全部无抓取**：§7 断言里的「Redis 命令率与连接数无关」「单节点投递率 ≤ 15 万/s」「presence 帧率 ≤ 订阅者×10/s」「回放洪峰在 `resume_replay_rate` 预算内」「排空在 `drain_window` 内」都是服务端 `/metrics`（admin HTTP）读数——loadgen 无抓取/无断言。
3. **08 号基线从未落地**：§1.2 包络仍是假设值（设计自述「没有任何压测数据」）——每连接内存、每连接 Redis 命令率、扇出比、发布每秒均无实测——M0 门禁「回填或修正」悬空。本 PR 的标定阶梯（§2c）补上。
4. **硬件现实**：本机 14 GiB（可用 ~5.5 GiB）+ 8 核 + 用户在用（另一项目 jest/esbuild）——**35 万与 100 万与 24 h 全量长稳均不可行**——门禁 PR 必须拆形：工具与断言全量落地 + 本机可行规模的全场景战役（等比缩小）+ 全量 runbook（部署环境执行手册——「文档一致」的 M6 面落 runbook）。

## 2. 改动面

### a. loadgen 扩展（`cmd/loadgen/`——07 号 harness 之上的增量）

- **presence 断言模式**：`OnPresence` 回调接线（当前零）——每频道 gen 单调断言（批内序——22 号的逐事件回调按批序走，gen 单调即覆盖批内与跨批）；**本人过滤断言**（事件 `SessionId` ≠ 自 `SessionID()`——收即 FAIL）；presence 事件计数进报告（join/leave 分列）。帧级断言（单帧多事件）SDK 面不可见（透明性）——**帧率断言走服务端指标**（下条）。
- **`/metrics` 抓取面**：`-metrics-addr` 键（admin HTTP 地址；配 token 时带 Bearer）——周期 scrape + 报告内嵌关键读数（`messageloop_connections_total` 系、Redis 命令率代理指标、投递率、`presence_batch_flush_seconds_count`（帧率——批窗口内 count 增量/时间 ≤ 本地订阅者×10/s）、`messageloop_recovery_*`）——**断言口径以报告内嵌读数为准**（不硬编码服务端指标名进断言逻辑——agent 定形：直接抓 Prometheus 文本格式解析最小子集 vs 引 prometheus 客户端库解析——按零新依赖原则优先自解析，report 定形并报告）。
- **故障/事件标记**：战役脚本驱动的外部事件（节点 kill / Redis 重启 / 排空触发）需要进报告时间轴——最小形：`-annotate <label>` 运行时 stdin/信号？（agent 定形：`SIGUSR1` 记事件 vs stdin 行 vs 无（时间戳对齐由报告 .log 直接承载——**取最简**，若最简即记录时间戳进日志流足够则不新增键——定形并报告）。
- **周期 checkpoint**：`-checkpoint <interval>` 键——每 N 秒输出一行渐进报告行（JSON lines——uptime/active/conns/直方图分位/seq gap 计数/断连码分布增量），终局报告保留——24 h 长稳的防丢底与漂移可见性（每行是完整快照，事后可拼曲线）。
- **本机战役安全护栏**：`-max-rss` 或不新增（agent 定形——至少 README 写明连接数×实测内存的估算式，战役脚本按标定表选规模）。
- 长稳模式的 goroutine/内存泄漏面：报告结构内的 map（gapStats per channel——rooms 有界；per-code 计数——码有界；直方图桶——有界）标注核查结论。

### b. 场景矩阵执行（§7 七场景——本机等比缩小版 + 断言口径不变）

- **组合口径**（旗标可组合即成场景——README 矩阵表逐场景列出旗标组合；`-scenario` 复合预设键**不新增**，除非 agent 定形论证必要——默认组合表）：
  1. 稳态（本机规模）：conns=N 标定上限 / pub-rate 等比 / duration ≥ 10 分钟——断言：各频道 seq 连续（gapStats 零 gap）、无 3512、Redis 命令率与连接数无关（1k vs N 两点对照——标定阶梯复用）。
  2. 节点 kill：双节点（本机 2×小规模）/ 杀一进程 → 全断风暴重连——断言：resume p99（等比上限——全量门禁 ≤30s 在 35 万——本机规模实测值 + 外推论证）、无 3515 级联、鉴权后端峰值受控（require_auth 关闭/代理鉴权两种形态跑法——agent 定形）。
  3. Redis 故障转移：杀 Redis → 重启（`docker restart` 编排）——断言：断连码分布（无大规模 3502/3513——零误判的客户端面）、恢复后无孤儿（重连成功率全量）。
  4. 滚动发布：排空一节点（drain 路径由战役脚本/Server API 触发——agent 定形）——断言：零 3503（per-code 断言）、单节点排空在 `drain_window` 内（事件时间轴）。
  5. 万人房间 presence=off（等比：千人房）：1k 订阅 / 200 msg/s / 6s 涌入（60s 万人涌入等比）——断言：投递率实测（本机单节点——对照 ≤15 万/s 门禁的外推）、零级联断开、presence 无孤儿（presence=off 下 vacuous——断言面留位）。
  6. 万人房间 presence=on + `presence_batching`（等比千人）：涌入风暴——断言：**帧率 ≤ 本地订阅者×10/s**（/metrics 的 `presence_batch_flush_seconds_count` 增量/窗口——服务端读数）、零级联断开、批内 gen 序（OnPresence 断言）、本人不收自己的 join（断言）、涌入后 presence 集合无孤儿（事后一致性快照——agent 定形断言口径）。
  7. 万人房节点死亡（等比）：含千人订阅的节点死亡——断言：回放洪峰在 `resume_replay_rate` 预算内（服务端指标/日志读数）、resume p99 等比上限。
- **断言双面**：门禁数字（35 万/100 万）在报告里逐条**外推论证**（实测值 × 放大因子 + 假设——明确标「外推，待部署环境全量验证」）；本机等比实测值本身作为工具正确性与机制存在性的证据。
- **传输范围**：WS + gRPC 双传输跑（QUIC/KCP 不进——§7 原文；单测+小冒烟既有覆盖）。

### c. 标定阶梯（并入的 08 号职责——回填 §1.2 包络）

- 1k → 5k → 10k →（机器允许则 20k）单节点阶梯：每连接服务端 RSS（/metrics 或进程 RSS）、每连接 Redis 命令率（两 broker 形态——memory 与 redis 对照）、扇出比实测（投递数/发布数）、发布每秒上限、resume 延迟基线（p50/p99）。
- 标定表进战役报告的「包络校准」节（§1.2 的实测回填——**设计文档本体不动**（20 号后的文档一致基线——回填数字落报告，设计修订属后续裁决）；显著偏离设计假设（如每连接内存 >2×假设）→ 报告显式标出并给修正建议。

### d. 战役报告 + runbook（`docs/testing/`）

- **报告**：`docs/testing/s1m-21-loadtest-report.md`——house 模板（Target commit/Scope/Evidence 标签/Verification performed 形态——照 phase-a-final-review.md）：标定表 + 七场景表（断言口径/实测值/外推论证/差距登记）+ 传输双面 + 24h 长稳的本机等比形态（如 2-6 h 有界跑——时间预算 agent 定形并报告）+ 伴随 .log（战役脚本输出原文）。
- **runbook**：全量门禁执行手册（`docs/testing/s1m-21-runbook.md`——agent 定形或并入报告节）：35 万（M2-M5 口径）与 100 万 + 24 h（M6）的节点数×规模×Redis 分片×启动顺序×LB 端点×断言读数位置×预期值——「文档一致」的 M6 面落这里；**整体替换升级演练**（:717-718——预发环境用 loadgen 演练「整体替换 → 全量重连」）写进 runbook 场景清单。
- **战役脚本**：可重放（脚本/Makefile/说明行——落点 agent 定形：`cmd/loadgen/scripts/` vs `docs/testing/` 附带——定形并报告）；服务器配置文件（多节点/双 Cell——20 号后的键面为准）随脚本落。

## 3. 硬性约束

- 只改 `cmd/loadgen/`（+ 新增 loadgen 文件）与 `docs/testing/` 的新文件；**服务端代码零改动**（断言全部读既有服务端行为与指标——若战役实测暴露服务端缺陷：报告登记，不修，属后续 PR）。
- `sdks/go` 面只读（loadgen 用 SDK 公开面——OnPresence 是已有公开 API）；proto 零改动；`go.mod` 依赖面：**零新依赖**（Prometheus 文本解析自写最小子集——若 agent 论证必要引库则报告偏差）。
- **本机规模护栏**：战役总内存预算 ≤4 GiB（服务端+客户端+Redis）——先标定后选规模；**绝不在用户在用机器上跑 24 h 全量**（长稳本机等比有界——时长定形并报告）。
- 不碰用户三在途文件（`docs/design/README.md`、`docs/design/2026-12-26-protocol-release-review.md`、`docs/design/2026-12-27-lynx-to-igniti-migration.md`）与 `docs/design/` 其他文件（20 号后的文档一致基线）。
- 不要 `git commit` / `git push`；Redis 测试（`internal/redistest` 面）不新增 DB 号（loadgen 不用测试 DB——战役 Redis 是独立实例或默认 0 号——**不得 FlushDB 测试共享实例**——战役 Redis 实例独立起（docker 端口隔离或独立 DB——agent 定形并报告，避免与既有测试 DB 分配冲突））。
- gofmt 你改动的文件；测试门禁：`go build ./...` + 五树 suite + `-race` 三包（回归电池——loadgen 扩展不碰服务端但门禁照跑）+ `cd sdks/go && go test ./...` + lint 0 + 双基线不回退 + **loadgen 单测**（presence 断言/gen 单调/本人过滤/checkpoint 行/metrics 文本解析——纯函数测试优先，不依赖真实服务器）。

## 4. 测试与验收

- **loadgen 单测**（loadgen_test.go 扩展 + 新文件）：presence 计数与 gen 断言逻辑（fake 事件流）、`/metrics` 文本解析子集（样例文本→读数）、checkpoint 行渲染、事件标记（若落）——不依赖真实服务器的纯函数测试优先。
- **战役可重放**：报告的每场景有对应命令行（README 矩阵表逐场景旗标组合——验收人可复跑）。
- **主 agent 验收面**：标定表数字合理性（每连接内存/命令率量级）、七场景断言口径对照 §7 表逐条核销、外推论证的假设显式、runbook 的 M6 完整性（节点数/Redis/LB/断言读数位置）、24 h 等比形态的时长与漂移可见性、报告 Evidence 标签一致、.log 伴随、服务端零改动核查（diff 面）。
- **DB**：零新测试 DB 号（§3 护栏——战役 Redis 独立实例）。

## 5. 非目标

- 本机跑 35 万/100 万/24 h 全量（硬件不可行——runbook 化，部署环境执行）；本 PR 不产出全量门禁的绿灯结论（等部署环境实测——报告只给等比实测 + 外推）。
- QUIC/KCP 进压测矩阵（§7 原文排除——单测+小冒烟既有）；loadgen 的 QUIC/KCP 支持（照旧不支持）。
- 服务端缺陷修复（发现即登记——修属后续 PR）；§1.2 设计文档的包络数字修订（回填进报告——设计修订属后续裁决）。
- §7 单元/仿真/集成三节（已有覆盖——internal/cluster/sim 与 Redis 集成测试在 09-22 号 PR 里落地——本 PR 只做压测节）。
- 混沌分区的自动化编排（§7 混沌节——分区的既有测试面在 integration（分区 fenced publish）；runbook 场景清单提点即可——agent 核查报告）。
- `-scenario` 复合预设键（默认旗标组合表文档化——除非 agent 论证必要）。
- 08 号「基线报告」作为独立 PR 复活（职责并入本 PR 的 §2c——规格已注明）。