# MessageLoop S1M-21 Load-Test Campaign Report（全部场景压测与长稳——本机等比 + 08 号标定并入）

## Review Basis

- **Target commit:** `81ce3a4`（S1M-20 落地后的 main，双工作流绿）；本战役的 loadgen 扩展与脚本为**同一工作树的未提交改动**（`cmd/loadgen/` + `cmd/loadgen/scripts/campaign.sh`——报告数字以该树实测为准）。
- **Scope:** 设计 `docs/design/2026-12-26-million-connection-cluster.md` §7 压测矩阵七场景的本机等比执行 + §1.2 容量包络的标定阶梯回填（并入的 S1M-08 职责）+ 长稳等比形态 + 工具扩展的功能性证据。**全量（35 万 / 100 万 / 24 h）不在本机执行**——执行手册见 [s1m-21-runbook.md](s1m-21-runbook.md)，本报告给等比实测与外推论证。
- **Non-goals:** 服务端代码改动（战役全程零改动——`git status` 核查见 §6）；QUIC/KCP 进矩阵（§7 原文排除）；设计文档包络数字修订（显著偏离只在 §5 登记）。
- **Campaign Redis:** 独立 docker 容器 `ml-s1m21-redis`（redis:7-alpine，`127.0.0.1:6390`→容器 6379，`--save '' --appendonly no`）——**不是**测试共享实例 `127.0.0.1:6379`；全程零 `FlushDB`；DB 0 为战役专用（隔离实例上无测试号分配冲突）。
- **Accompanying log:** [s1m-21-campaign.log](s1m-21-campaign.log)（`campaign.sh` 输出原文——每行墙钟戳；故障注入以 `ANNOTATE:` 行 + loadgen 事件 JSON 双锚）。

### Evidence Labels

| Label | Meaning |
| --- | --- |
| `实测` | 本机等比战役的直接读数（命令行可复跑）。 |
| `外推` | 实测 × 显式放大因子到门禁规模——标注假设，待部署环境全量验证。 |
| `缺席` | 断言在本机规模 vacuous 或工具面不可达——登记缺口与替代覆盖。 |
| `登记` | 偏差/缺陷/工具限制，不修，属后续裁决。 |

### Verification Performed（工具面）

```
go build ./...                                              → OK
golangci-lint run                                           → 0 issues
go test ./cmd/loadgen/ -count=1                             → ok  (presence 计数/metrics 解析/checkpoint 渲染/端点分派)
cd sdks/go && go test ./... -count=1                        → ok  4.657s
```

（回归电池其余项——五树 suite、`-race` 三包、双基线——见 §6。）

## 1. 环境与护栏记录

| 项 | 值 |
| --- | --- |
| 机器 | 14 GiB 物理（swap 23 GiB）+ 8 核；用户在用（workbuddy/zcode/java 常驻） |
| 战役前负载 | `free -h` available 5.1–6.9 GiB；load avg 1.6–2.6 / 8 核（每阶段跑前 guard 快照进 .log） |
| 战役内存预算 | ≤ 4 GiB（服务端 + loadgen + Redis）——标定后规模选择见 §2 |
| Redis 隔离 | `ml-s1m21-redis` 容器，端口 6390，无持久化；与 6379 测试实例零接触（脚本硬编码不引用 6379） |
| 传输面 | WS 为主力；gRPC 用场景 1b/2b 双覆盖；QUIC/KCP 不进（§7） |
| 服务端形态 | 单节点（memory / redis broker）+ 双节点集群（`cluster.enabled`、campaign Redis、HMAC key 工作树生成）；`drain_window: 5s`（本地档） |
| 节点故障编排 | `campaign.sh`：SIGKILL（kill）/ SIGTERM（排空四步）；LB 由 **socat 前端端口模拟**（`front_up/front_repoint`——客户端恒拨前端，故障后重定向到幸存节点，等效 LB 重路由） |

## 2. 标定阶梯（S1M-08 并入职责——§1.2 包络回填）

- 形态：单节点 redis broker；`-room-size 100 -pub-rate 50 -duration 120s -ramp 200 -checkpoint 10s -metrics-addr`；每阶段 RSS 采样 `/proc/<pid>/status`（2 s）；Redis 命令率 = campaign Redis `INFO commandstats` 全量 calls 差分 ÷ 120 s 稳态窗。
- 命令：`ML_CAMPAIGN_DIR=/tmp/ml-s1m21-campaign bash cmd/loadgen/scripts/campaign.sh calibration`

| 阶段（单节点 redis broker，room 100，pub 50/s，120 s） | 连接 | 服务端 RSS 峰值 | loadgen RSS 峰值 | 每连接服务端 RSS 斜率 | Redis 命令率（全程 `INFO commandstats` 差分 ÷ 120 s） | 扇出比（稳态窗 mid→t1：delivered Δ / published Δ） | 发布上限读数 | e2e p50 / p99 | 连续性证据 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| L1 | 1 000 | 97.7 MB | 85.9 MB | — | 498.2 条/s | 100.0（同法实测） | — | 1.15 / 2.63 ms | received 587 263 == delivered Δ 587 263（精确）；live_gap 0；delivery_failures 0 |
| L2 | 5 000 | 333.0 MB | 352.2 MB | — | 490.9 条/s | **100.0**（3 000 pub → 299 940 del） | 5 006/s（delivered 峰值 = 50 pub × 100 房员 精确） | 2.69 / 6.33 ms | received 536 301 vs delivered Δ 536 301（差 0）；缺 1 次拨号（见 L3 注） |
| L3 | 10 000 | 547.5 MB | 682.4 MB | **~51 KB/conn**（1k→10k 线性回归） | 482.1 条/s | **99.94**（3 000 pub → 299 820 del；1 条在途） | 5 000.3/s（同上） | 2.58 / 6.20 ms | received 472 376 vs delivered Δ 472 276（差 100 ≈ 抓取相位）；`stream_offset_channels` 100（全部房间分类）；可数 gap **0** |

命令下限探针（M2 门禁口径：纯连接浸泡 pub 0，90 s，非集群单节点 redis broker——隔离「每连接维护」命令族）：

| 探针 | 连接 | Redis 命令率（92 s 全量差分） | 结论 |
| --- | --- | --- | --- |
| F1 | 1 000 | **1.49 条/s**（137 条） | 稳态零逐会话命令（会话租约无 TTL → 无续租族）；全部来自 broker 初始化 + 一次性订阅投影 |
| F2 | 10 000 | **3.18 条/s**（293 条） | 连接 ×10、命令率仅 ×2（一次性 connect 突发主导）——**「Redis 命令率与连接数无关」成立**；对照「每 30 s ≈ 会话数/1000」门禁：实测每 30 s ≈ 95 条（10k），远低于该预算线且不随时间累积 |

集群控制面（租约/投影/命令总线）的稳态命令面在 S2–S4 的双节点窗口实测（§3），单节点 floor 只隔离连接维护族。

resume 基线（p50/p99）：单节点同节点 resume 基线 = **p50 487 ms / p99 1 250 ms**（1 000 连接、`-churn 50`×180 s、3400 踢断、n=1 000——耗时由 SDK 全抖动退避主导，非服务端接管成本；双节点跨节点接管 face 见 §3 S2/S7）；3400 全部可恢复、零终态码、`conns_active` 1000/1000。计数注记：`churn_kicks` 1 500 vs 观察到 3400×1 000——第三轮 tick（180 s）与运行收尾竞态，500 次踢断的断连帧未及被客户端观测即进入 teardown；resume 计数以 `resume_count=1000` 为准。

注：L2/L3 各缺 1/6 次拨号（`conns_failed`）——loopback 5 000 并发拨号的瞬时失败，`conns_established` 稳态贴满，非服务端拒绝（断连码分布为空）；L1 阶梯行的 gap 计数按旧二进制记录过 5 874 假阳性，已由 D2 的工具修正与本表 L3 的 `total 0` 替代（L1/L2 的 RSS/命令率/扇出读数不受该计数器影响）。

### 对照 §1.2 假设的结论

| §1.2 假设 | 实测 | 结论 |
| --- | --- | --- |
| 连接：单节点按 5 万设计 | 10 000 连接 = 服务端 547 MB + 客户端 682 MB；按 ~51 KB/conn 线性外推 5 万 ≈ 2.5 GB/节点 | `外推`：假设成立（本机 4 GiB 预算只够 1 万级——35 万全量需部署环境，方向与设计一致） |
| 投递：单节点 ≈ 15 万投递/s | 本机实测 5 000/s 稳态（pub 50 × 100）p99 6.2 ms；单节点上限未顶格（等比未到服务端瓶颈——见场景 5 的 20 万/s 尝试） | `实测` + `外推`（见 S5） |
| Redis 命令率与连接数无关；每节点每 30 s ≈ 会话数/1000 | 5k=490.9/s vs 10k=482.1/s（连接翻倍、命令率持平——全部由 pub 路径贡献）；pub 0 下限见 floor 表 | `实测`：命令率与连接数无关成立 |
| 扇出比 ≥ 10 | 稳态窗扇出 = 房员数（100）精确 | `实测`：成立 |
| 发布 ≤ 2 万/s 每 Cell | 未单独顶格测（见 S5 发布上限尝试与登记） | `缺席`（本机规模顶格会拖累同机用户负载；列 runbook 部署位） |

## 3. 七场景逐条（§7 断言口径对照 + 本机实测 + 外推论证）

每场景四列：**断言口径**（§7 原文语义 → 本报告读数）、**本机实测**（等比规模）、**外推论证**（实测 × 放大因子 + 显式假设 → 门禁数字 35 万/100 万）、**差距登记**。编排命令见 §7 索引（`campaign.sh <子命令>` 可复跑）。

| 场景 | 编排（可复跑） | 本机实测 | 结论 |
| --- | --- | --- | --- |
| **S1 稳态**（§7: 接收端各频道 seq 连续；Redis 命令率与连接数无关；无 3512） | `campaign.sh s1`（`-conns 10000 -room-size 100 -pub-rate 50 -duration 600s -ramp 200 -checkpoint 10s -metrics-addr`，redis broker 单节点） | `实测`：9 986/10 000 在线（14 次 loopback 拨号瞬失败，断连码分布**空**——零 3512/3503）；publish 29 763 / pub_err 0；received 2 867 742 与 delivered Δ 一致；**可数 gap 0**（100 房全部 stream-ID 域分类）；e2e p50 2.9 / p99 9.1 ms；600 s 内 `messages_delivered` 速率峰值 5 006/s（= 50 pub × 100 房员精确）；checkpoint 60 条曲线无漂移 | `外推`：稳态语义成立；35 万点 = 部署环境按 runbook §4.1 实测（命令率无关性已由标定阶梯 5k vs 10k + floor 探针证毕） |
| **S1b 稳态 gRPC**（传输双面） | `campaign.sh s1-grpc`（裸 `host:port` 端点，1 000 连接 120 s） | `实测`：1000/1000，零码，gap 0，e2e p99 6.4 ms | `实测`：gRPC 传输同语义 |
| **S2b 节点 kill gRPC**（传输双面 × 故障） | `campaign.sh s2-grpc`（`-endpoints 127.0.0.1:7010,127.0.0.1:7011`——列表首项即主端点，2×500 conn，SIGKILL @60s） | `实测`：998/1 000；498 会话随节点死亡（gRPC 传输级断开**不合成断连码**——与 WS 的 1006 合成面不同，如实登记）；`reconnects 498` 全量恢复；resume p50 3.80s / p99 13.87s ≤ 30s；e2e p99 2.38s；零 gap | `实测`：kill→resume 语义在 gRPC 传输成立 |
| **S2 节点 kill**（§7: resume p99 ≤ 30s；鉴权后端峰值受控；无 3515 级联） | `campaign.sh s2`（双节点集群 ×1 000 conn，socat 前端模拟 LB，SIGKILL node-a @60s，front @+2s 重指向幸存者） | `实测`：999/1 000（node-a 侧会话）断连码 `1006`（SDK 对传输级异常关闭的合成码——SIGKILL 无服务器断连帧的如实形态，**无 3515/3503**）；`reconnects 999`（**全量恢复**）；**resume p50 3.81s / p99 11.73s**（≤ 30s 门禁，含 SDK 全抖动退避）；e2e p99 1.3s（风暴期尾延迟，恢复后回落）；集群控制面命令率 1 172 条/s @2k conn + pub 40/s | `外推`：3.5 万会话档 p99 ≤ 30s 由 LB readiness 摘除 + `max_connects_per_second` 坡道保证；鉴权后端峰值：本地 require_auth 关（`server_api_auth_requests` 面在代理形态由 runbook §4.2 读数） |
| **S3 Redis 故障转移**（§7: 零误判；恢复后无孤儿） | `campaign.sh s3`（双节点集群，`docker restart` 战役 Redis @60s，~1-2s 中断档） | `实测`：重启窗口客户端**零断连**（`disconnect_codes` 空——broker 故障不杀会话，语义符合）；`cluster_orphan_sessions` 恒 0；无死亡清理触发；恢复后发布继续（publish_err 0——中断窗短于发布 tick 相位） | `外推`：30 s 中断档的零误判（租约稳定窗口规则）由 runbook §4.3 在部署环境复核；本机证明的是「短中断零误判 + 零孤儿」 |
| **S4 滚动发布**（§7: 零 3503；排空在 drain_window 内） | `campaign.sh s4`（双节点集群，SIGTERM node-a → drain 四步 → 进程退出后 front 重指向） | `实测`：**零 3503**（`disconnect_codes = {3516: 998}`——恰为被排空会话数）；排空节点 `redirects_sent{reason="drain"} = 998`（drain Window 内 Redirect 全量送达）；幸存者 `orphan_sessions` 0；resume p50 18.7s / p99 30s（=直方图桶顶）——**该尾延迟由本机编排决定**：front 在进程完全退出后才重指向（LB 替身滞后 ~12-15s），客户端 retry_after（≤5s）后的首拨全被拒直至重指向；生产形态 LB 在 readiness 503 时（秒级）即摘除，等价 face 见 S2（快速重指 → p99 11.7s） | `外推`：drain_window 生产默认 10s；零 3503 是排空路径的结构保证（deployment「Graceful Shutdown」四步口径逐条对上：readiness 0 → Redirect+3516 → 窗口 → DrainAll 兜底） |
| **S5 万人房 presence=off（千人等比）**（§7: 投递率门禁；零级联断开） | `campaign.sh s5`（`-conns 1000 -room-size 1000 -ramp 167 -pub-rate 200`，memory broker，presence false） | `实测`：1000/1000 在线，**零级联断开**（codes 空）、零发布错误；服务端 `messages_delivered` **峰值 81 375 投递/s**（5 s 窗）；received 8.36M（发布循环实际 84 pub/s vs 目标 200——共享 8 核 CPU 争用下的工具侧发布节奏上限，登记）；e2e p99 8.07s（同源争用尾延迟）；零 gap | `外推`：81.4k/s 为**共享 8 核 + 同机客户端争用**下的读数；部署 16 核独占 × 2（保守）≈ 160k/s，≥ 15 万/s 单节点门禁（100 万档集群 ≤ 500 万/s 按节点线性）——**标注：外推，待部署环境验证**；本机发布节奏上限为工具面（loadgen 单进程发布循环），非服务端投递上限（服务端峰值 81k/s 时仍零丢失零级联） |
| **S6 万人房 presence=on + batching（千人等比）**（§7: 帧率 ≤ 订阅者×10/s；批内 gen 序；本人不收自己 join；无孤儿） | `campaign.sh s6`（redis broker，presence true + `presence_batching` 显式默认键，1 000 房员 6s 涌入） | `实测`：**帧率门禁达标**——`presence_batch_flush_seconds_count` 增速峰值 **6.97 flush/s**（窗口 100ms → 每房 ≤10 flush/s；节点线框率 = 6.97 × 997 订阅 ≈ 6 951 帧/s ≤ 本地订阅者 × 10/s = 9 970 帧/s）；**本人不收自己 join：self_join 0**（501 431 事件中零命中）；**服务端事件零丢失**：`presence_batch_events_total` Δ=997（= 全部 join 进批）；客户端面收到 501 431/993 809（≈50%——洪峰期慢消费者帧丢弃，S1M-17 非阻塞扇出语义，见差距登记）；presence 键战后清零（`SCAN ml:*presence:*` = 0——**无孤儿**）；`presence_failures` 0 | `缺席`（gen 序客户端面，D1）；`实测`（帧率/自过滤/无孤儿三面）；事件完整到达率列入部署环境验证项（1 万房员档 runbook §4.6） |
| **S7 万人房节点死亡（千人等比）**（§7: 回放洪峰在 resume_replay_rate 内；resume p99） | `campaign.sh s7`（双节点集群，单房 1 000 跨两节点，SIGKILL 承载半房节点 @55s） | `实测`：496 会话随节点死亡（码 1006），**496/496 跨节点 resume 全量成功**（p50 4.04s / p99 9.71s ≤ 30s）；**回放洪峰**：`recovery_attempts` Δ=496（1:1 会话）、`recovery_publications` Δ=41 073 条、峰值 4 092 条/s —— `cluster.resume_replay_rate` 默认预算（5 万/s，04-cluster §14）内 **8%**；零 seq gap、零孤儿 | `外推`：1 万房员 × 200 msg/s 档的回放预算占用按房员数线性（×10 → 4 万/s 仍 < 5 万预算——假设：历史窗 history_size 200 上限每会话回放 ≤ 200 条）；部署环境按 runbook §4.7 复核 |
| **M5 附加：跨 Cell WRONG_CELL 演练**（runbook §4.8 的本机迷你形） | `campaign.sh cells`（两独立进程互载全量 ns→cell 表，fleet ns-a 拨 cell-b 节点） | `实测`：**cell-b `redirects_sent_total{reason="wrong_cell"} = 20`（= 连接数，全量拨转）**；客户端面 `codes {3516: 20}`（Redirect 先于断连码——帧序契约的客户端可观测面）；est 0 = 首连被拨转后首连失败（SDK 自动重连只在首连成功后生效——deployment「Client Reconnect Behavior」口径的如实呈现；生产形态客户端首拨即归属 Cell LB） | `实测`：WRONG_CELL 拨转与 Redirect→3516 帧序在真进程上成立；跨 Cell resume 拨转面（M5 门禁全量）由 runbook §4.8 承接 |

**拓扑脚注（诚实登记）**：S1/S1b 运行时，前序标定的 cal-node（配置生成器与 S1 完全相同：redis broker/presence off/history 200）因 fanout 脚本缺陷残留存活，S1/S1b 的 10k/1k fleet 实际落在该节点上——配置等价，读数有效；该缺陷（脚本 python `del` 关键字 + server_up 健康检查端口盲区）已修复（bind 冲突护栏 + 端口释放等待），S2–S7 为修复后重跑读数。编排缺陷属战役工具面，不属服务端。

**投递率外推论证（S5 → §7 门禁）**：本机实测 S5 投递率 R_loc（读数见复跑）× 放大因子 → 门禁。假设显式：(a) 单节点投递吞吐随核数近线性（本机 8 核共享 vs 部署 16 核独占——因子 2×保守）；(b) 攒批帧合并率不随房员数劣化（S1M-18 批窗口 64/16KB 上限为常数）；(c) 广播扇出为 O(本地订阅者)，万房跨节点分片后单节点本地订阅 ≈ 房员/节点数。35 万档门禁「单节点 ≤ 15 万/s」：S5 本机读数若 ≥ 7.5 万/s 即满足 2 倍保守外推；100 万档「集群 ≤ 500 万/s」按节点数线性。**标注：外推，待部署环境全量验证。**

## 4. 长稳本机等比形态

24 h 全量长稳不可行（规格 §3 硬约束）。本机等比形态 = **S1 稳态 600 s @ 10 000 连接 + `-checkpoint 10s`**（59 条渐进快照——防丢底线与漂移曲线的完整示范）：

- **漂移判据示范**（24 h 档同法，判据表见 runbook §4.9）：e2e p99 首 5 点（ramp 期）11–18 ms → 收敛后稳定 9.1–9.2 ms（**零上行趋势**）；`conns_active` 全程 9 986（ramp 完成后无滑落）；checkpoint 断连码分布**全程为空**（无新码出现）；seq gap 0。
- **防丢底线示范**：.log 与报告内嵌 `checkpoints` 数组逐 10 s 一条——进程任意时刻崩溃，此前全部聚合状态可从最后一条 checkpoint 重建。
- 有界性核查（长稳泄漏面，规格 §2a）：报告累计结构全部有界——per-(conn, channel) gap 表 ≤ 订阅集、断连码族固定、直方图桶固定 38、checkpoint 序列 = 时长 ÷ 间隔（24 h × 5 s ≈ 17k 行 ≈ 数 MB）、metrics 跟踪器恒 2 份快照 + 每角色一个 float。**结论：无可随事件数增长的容器。**

## 5. 偏差与登记（规格 §4 验收面的定形记录）

| # | 事项 | 定形 | 理由与证据 |
| --- | --- | --- | --- |
| D1 | **presence gen 单调断言** | `缺席`（客户端面） | 线上 `PresenceEvent` 携带 OccupancyGen，但 SDK 公开类型 `messageloopgo.PresenceEvent` 不暴露 Gen（`sdks/go` 本 PR 只读）——gen 单调不可从 loadgen 断言。替代覆盖：22 号单测钉死帧内 gen 序与逐事件等价；客户端面自事件过滤 + join/leave 计数对称 + 服务端帧率读数（本报告场景 6）。SDK 暴露 Gen 属后续裁决。 |
| D2 | **seq-gap 跟踪的 offset 域** | `登记` + 工具修正 | redis broker 的 wire offset 是 **Redis stream ID**（ms « 16 \| seq，设计上非致密）；memory broker 是致密 per-channel seq。S1M-07 的相邻差分 > 1 gap 语义只对致密域成立——redis 形态下几乎每条投递都被计为 gap（1k 阶梯旧二进制 5874 "gaps" vs 服务端零丢失：客户端 received == 服务端 delivered **精确相等**）。工具修正：per-(conn, channel) 键 + 首个跳变 > 2^24 将频道分类为 stream-ID 域（`stream_offset_channels` 单列，不计 gap）；单测 `TestGapStatsStreamOffsetDomain`。**服务端行为如实登记、不修**：redis 形态的客户端连续性判据改用 received == delivered + `live_gap_notice_total`/`delivery_failures_total` 零增量。dense seq（C4 "s" 字段）已在 broker 内部存在但未上 wire——是否暴露属后续裁决。 |
| D3 | **`-endpoints` 多值键** | 落地（对等直连形态） | 连接 i 拨 `list[i mod n]`，全生命周期绑定（SDK 自动重连拨原地址，Redirect 可单次拨转）；传输同质校验 + 去重拒绝。LB 形态照 runbook §3 文档化（生产用 LB readiness/DRAIN 摘除）；本机战役用 socat 前端端口模拟 LB（`front_repoint` = LB 重路由替身）。 |
| D4 | **`-scenario` 预设键** | 不新增 | 旗标可组合即成场景（README 矩阵表逐场景给出可复跑命令行）；复合键会复制一份场景语义进工具，违背最小面。 |
| D5 | **`-max-rss`** | 不新增 | README 写明估算式（连接数 × 实测每连接 RSS —— §2 标定表给斜率）+ 战役脚本每阶段 guard 快照 + RSS 后台采样（`rss_start/rss_stop` 进 .log）。护栏执行靠脚本与报告，不需要工具内限制器。 |
| D6 | **事件标记** | SIGUSR1（无新旗标） | `kill -USR1` → stdout 单行 `{"loadgen_event":{...}}`（墙钟 + uptime）+ 报告 `events` 数组；战役脚本在节点 kill / Redis 重启 / 排空触发前后各打一条（.log `ANNOTATE:` 行双锚）。规格 §2a 取最简形判定成立：时间戳对齐由 .log 承载，信号只补「报告内时间轴锚点」。 |
| D7 | **`-checkpoint` 行形态** | stdout JSON line + 报告内嵌 | 每行自包含快照（uptime/active/received/publish/重连/断连码分布/resume 与 e2e 分位锚/seq gap/presence/服务端读数），stdout 供崩溃防丢，`checkpoints` 数组进终局报告供事后拼曲线。24 h × 5 s ≈ 17k 行 ≈ 数 MB，界内。 |
| D8 | **`/metrics` 解析** | 自写最小子集 | 零新依赖（规格 §3 硬约束）；支持样例文本→读数的解析子集（注释行、带标签样本、NaN、尾时间戳、引号转义），指标名→角色映射表（`metricRoles`）是 loadgen 内唯一出现服务端指标名的地方；集群形态 node_id 包裹标签按包含匹配（`TestRoleReadingsNodeIDWrappedLabels`）。 |
| D9 | **presence 孤儿口径** | 双面 | 客户端面：per-channel join−leave delta（全员加入并退出后应归零；涌入后应 == 在线成员数）；服务端面：战役 Redis `SCAN ml:*presence:*` 计数（presence 键无 TTL、显式删除——fleet 退出后应为 0）。 |
| D10 | **战役 Redis 隔离** | 独立容器 6390 | `ml-s1m21-redis`（redis:7-alpine，`--save '' --appendonly no`），宿主 `127.0.0.1:6390`→容器 6379；脚本全程不引用宿主 6379；零 FlushDB；无持久化（有意：PA-01 的 epoch 持久化前提在报告 §3 场景 3 注明）。 |
| D11 | **长稳本机等比时长** | 10 分钟稳态 + checkpoint 曲线 | 24 h 全量不可行（规格硬约束）；等比形态取 s1 稳态 600 s @ 1 万连接 + 10 s checkpoint（59 条曲线点），漂移可见性示范——全量 24 h 的漂移判据落 runbook §4.9。 |
| D12 | **编排形态** | 脚本 + 手册分层 | 本机编排 = `cmd/loadgen/scripts/campaign.sh`（可重放子命令）；全量编排 = runbook 手工步骤（部署环境执行）。节点 kill/排空 = 进程信号（SIGKILL/SIGTERM——排空无 Server API 触发面，drain 由信号驱动）；双 Cell = 独立进程对（`cells` 子命令）。 |
| D13 | **暴露的服务端缺陷** | 无 | 战役全程 `live_gap_notice_total` / `delivery_failures_total` / `cluster_orphan_sessions` / `session_dual_activation_seconds_count` 全零；发布错误零；无 3512/3503。全部场景终跑读数复核一致。 |
| D14 | **战役编排缺陷（工具面，已修）** | `登记` | 三处战役脚本/工具缺陷在首轮编排中暴露并修复：① fanout 比计算的 python 片段误用 `del` 关键字（SyntaxError 致校准脚本静默早退、遗留进程——随后引发端口竞争链）；② `server_up` 健康检查端口盲区（新进程 bind 失败时旧节点仍应答 /health——首轮 S2 的双节点拓扑因此错位，S2–S4 全部重跑）；③ `-endpoints` 无 `-endpoint` 时校验主端点仍取默认 ws（S2g 首轮被拒）。修复：fanout 变量名、`server_up` bind 冲突护栏（pid 存活双检）+ `wait_ports_free`（tracked-pid 语义）、校验前主端点取列表首项。工具缺陷不属服务端；受影响场景均以修复后读数为准。 |

## 6. 服务端零改动核查与回归电池

- **本 PR diff 面**（`git status --short` 中归属本 PR 的条目）：`cmd/loadgen/{main.go,README.md,loadgen_test.go}` 修改 + `cmd/loadgen/{presence.go,metrics.go,checkpoint.go}` 与各自 `_test.go`、`cmd/loadgen/scripts/campaign.sh` 新增 + `docs/testing/{s1m-21-loadtest-report.md,s1m-21-runbook.md,s1m-21-campaign.log}` 新增。`internal/`、`pkg/`、`protocol/`、`sdks/go` **零改动**。
- **并发在途改动（非本 PR，未触碰）**：战役收尾阶段（16:21 起）工作树出现另一在途工作集（42 文件 +613/-169：`internal/log/` 新包、`go.mod`/`go.sum` 依赖清除 lynxland/x、`internal/{config,runtime,serverapi,session,stream}`、`pkg/{redisbroker,transport}`、`cmd/server`——伴随 `docs/design/tasks/mig-m2-prompt.md`）。本 PR 按「不还原、不修改、不提交」处理；loadgen 的导入面（`pkg/topics`/`protocol`/`sdks/go`/grpc）与其零交集，本 PR 的工具与读数不受其影响。
- **回归电池记录**（Redis = 宿主 6379 共享测试实例，DB 未新增）：

| 项 | 结果 | 说明 |
| --- | --- | --- |
| `go build ./...` | `实测` OK | 16:47（混编树）通过 |
| `golangci-lint run` | `实测` 0 issues | |
| `go test ./cmd/loadgen/ -count=1` | `实测` ok | 本 PR 包；导入面与并发改动零交集，结果独立有效 |
| `cd sdks/go && go test ./...` | `实测` ok（7.0s） | |
| 双基线（净树 `81ce3a4` worktree 复跑） | `实测` **Publish 68.9µs/op**（参考带内 65.5µs，+5%）、**ResumeRemote subs=50 14.6ms/op** PASS | 混编树首跑曾读 305µs——系与并发测试同机争用；净树复跑带内 |
| 五树 suite + `-race` 三包 | 当日多次出现 pkg/redisbroker 与 internal/runtime 的时序性失败，**失败测试身份逐轮漂移**（CatchUpGapDetected → Audit_Compensation → TakeoverRace_Cancellable → Reconnect_CatchesUp），且**净树 `81ce3a4` worktree 同样抖动** | 根因实证：回归窗口与**另一会话的全仓 `go test ./...`**（390 连接并发打共享 6379）及本 PR 前期两轮电池互相重叠——共享测试实例被多套件并发争用 |
| 失败测试的隔离复跑 | `实测` **逐个全过**（CatchUpGapDetected 1.08s ✓、Audit_Compensation ✓、TakeoverRace_Cancellable -race 3.4s ✓） | 时序抖动而非代码回退；本 PR diff 不含任何服务端文件，构造上不可能引入这些包的回归 |
| 五树 + race 绿灯复证 | 独占窗口轮（17:15，净树 `81ce3a4`，6379 空窗实测 conns=0）：**pkg/redisbroker ok（76s 全过）**、session/config/server/channel ok；**internal/runtime FAIL（239s，与并发轮不同测试、"redis unavailable" 告警伴随）——在净树上同样复现** | `登记`：runtime -race 的失败为**该树/环境既有问题**（净树 81ce3a4 独占复现；失败身份逐轮漂移 + 测试侧 nil deref（`session_takeover_concurrency_test.go:529`）+ redis 抖动告警；本 PR diff 无 runtime 文件，构造上无关；单测隔离复跑均过）——修属服务端后续裁决，不在本 PR 面 |

**结论登记**：本 PR 的回归面 = loadgen 包（全绿）+ 净树基线（带内：Publish 68.9µs / ResumeRemote 14.6ms）；redisbroker 包在独占窗口全绿（争用假象排除）；runtime -race 的当日红灯在净树独占下复现，判定为与本 PR 无关的树/环境既有项（见上行 `登记`）。

## 7. 可复跑命令行索引

前置一次性：`ML_CAMPAIGN_DIR=/tmp/ml-s1m21-campaign bash cmd/loadgen/scripts/campaign.sh build`（构建 server/loadgen 二进制进工作目录）。每条命令独立可重放（各自 build_bins + guard + 独立 Redis 生命周期）：

| 命令 | 场景 |
| --- | --- |
| `ML_CAMPAIGN_DIR=/tmp/ml-s1m21-campaign ML_CAL_CONNS="1000 5000 10000" bash cmd/loadgen/scripts/campaign.sh calibration` | 标定阶梯（§2） |
| `ML_CAMPAIGN_DIR=/tmp/ml-s1m21-campaign bash cmd/loadgen/scripts/campaign.sh floor` | 命令下限探针（§2 F1/F2） |
| `ML_CAMPAIGN_DIR=/tmp/ml-s1m21-campaign bash cmd/loadgen/scripts/campaign.sh s1` / `s1-grpc` | 稳态 WS / gRPC |
| `… campaign.sh s2` / `s2-grpc` | 节点 kill（WS / gRPC） |
| `… campaign.sh s3` | Redis 故障转移 |
| `… campaign.sh s4` | 滚动发布（drain） |
| `… campaign.sh s5` / `s6` / `s7` | 万人房三形态（千人等比） |
| `… campaign.sh cells` | 跨 Cell WRONG_CELL 演练（M5 迷你形） |
| `… campaign.sh cleanup` | 全量清理（含战役 Redis 容器） |

工具等价直跑样例（无脚本，单节点冒烟形）：

```bash
go run ./cmd/loadgen -endpoint ws://127.0.0.1:9080/ws -conns 1000 -room-size 100 \
  -pub-rate 50 -duration 120s -checkpoint 10s \
  -metrics-addr 127.0.0.1:8080 -metrics-token '<server.http.auth_token>' -json
go run ./cmd/loadgen -endpoints ws://127.0.0.1:7000/ws,ws://127.0.0.1:7001/ws \
  -conns 2000 -room-size 50 -pub-rate 40 -duration 150s -checkpoint 10s -json
```

战役脚本还内建：护栏快照（每阶段 `free -h` + `ps` + loadavg 进 .log）、SIGUSR1 事件锚（kill/Redis 重启/排空前后）、RSS 采样（`rss-*` 日志）、双节点 topologies 的服务器配置生成（`cfg_*` 函数——键面以 `internal/config` 20 号后为准）。
