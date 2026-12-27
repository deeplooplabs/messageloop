# S1M-21 全量门禁执行手册（runbook）— 35 万（M2–M5）与 100 万 + 24 h（M6）

| 字段 | 值 |
| --- | --- |
| 依据 | [百万并发集群设计](../design/2026-12-26-million-connection-cluster.md) §5.2 环境需求表、§5.1 里程碑门禁（:618-623）、§7 压测矩阵（:726-764）、:717-718（整体替换升级演练）、[deployment](../deployment.md) Graceful Shutdown / Client Reconnect Behavior / Multi-Node Cluster / Cells、[集群指南](../developer/04-cluster.md) §2/§14-19 |
| 工具 | `cmd/loadgen`（旗标与报告字段见其 README）；本机等比战役的实测证据与外推论证见 [s1m-21-loadtest-report.md](s1m-21-loadtest-report.md)；可重放编排样例 `cmd/loadgen/scripts/campaign.sh` |
| 状态 | 手册（部署环境执行后回填实测列——本 PR 不产出全量绿灯，规格 §5 非目标） |

## 0. 断言读数位置（全局约定）

每个场景的断言从三处读，编号 R1/R2/R3：

- **R1 — loadgen 报告**（每台压测机每个进程 `-json` 输出）：`disconnect_codes`（零 3503 / 无 3512 / 无大规模 3502/3513）、`resume_latency`（p99）、`seq_gaps`（零 gap）、`reconnects`（全量恢复）、`presence`（self-join 0、join-leave delta）、`conns_established/conns_active`（全量在线）、`server_metrics`（各节点读数的客户端视角镜像——仅当 `-metrics-addr` 指向聚合面）。
- **R2 — 各节点 `/metrics`**（admin HTTP，`server.http.auth_token` Bearer；文本格式直接 grep，字段名以 `internal/metrics/metrics.go` 为权威）：`messageloop_connections_total{transport}`（按 transport 在线数）、`messageloop_messages_published_total` / `messageloop_messages_delivered_total`（投递率与扇出比）、`messageloop_presence_batch_flush_seconds_count`（presence 帧率分母）、`messageloop_recovery_total` / `messageloop_recovery_publications_sum`（回放洪峰）、`messageloop_redirects_sent_total{reason="drain"|"wrong_cell"}`（排空/Cell 门）、`messageloop_cluster_orphan_sessions`（零误判）、`messageloop_server_api_rpc_total{rpc="Authenticate"}` + `auth_cache_misses_total`（鉴权后端峰值）、`messageloop_session_dual_activation_seconds_count`（无双活）。
- **R3 — 节点日志**（结构化 slog，grep 关键字）：drain 四步行、death-cleanup 三阶段行、`resume` 接管警告行（应为零）。

**全量口径**：R1 断言在**每个** loadgen 进程上成立；R2 断言在**每个**节点上成立（逐节点抓取或聚合面求和后按节点数均摊）。

## 1. 环境需求（设计 §5.2 表，门禁前置）

| 用途 | 服务端 | 压测机 | Redis |
| --- | --- | --- | --- |
| M2–M5（35 万） | 10 节点 × 3.5 万；每节点 16 核 32 GB 起步（按 M0 实测每连接 RSS × 3.5 万 + 50% 余量复核） | 2–3 台（16 核 32 GB），共 7 个 loadgen 进程 | 1 个分片（standalone，非 Cluster；32 GB 内存档） |
| M6（100 万） | 35–40 节点（同上规格） | 7 台，共 20 个 loadgen 进程 | 1 个分片（32 GB） |

前置清单：

1. 全部节点同一二进制版本（`go build -trimpath`；版本号进部署记录）。
2. NTP 就绪（loadgen 的 e2e 延迟 = 接收方 now − 发送方 sent_at，跨机依赖时钟同步）。
3. LB：readiness 探针接 `/health`（drain 时 503 自动摘除）；TCP 直通 WebSocket 升级与 gRPC。
4. 每节点 `ulimit -n` ≥ 连接上限 × 2 + 系统余量；conntrack 上限复核。
5. `require_auth` 形态二选一并记录：代理鉴权（auth proxy 后端压测峰值计入场景 2 断言）或 `require_auth` 关 + 静态 `server.namespace`（本地等比战役用此形态）。
6. 通道策略：压测频道 `history_size` 收紧（大频道 policy 建议，见 deployment「Large-Channel Policy Recommendations」），presence 房间按场景开关。

## 2. 服务器配置基线

以 `configs/cluster-example.yaml` 为基（两节点示例见 04-cluster §2.3；Cells 表见 deployment「Cells」节）。压测追加键（20 号后的键面）：

```yaml
server:
  namespace: "prod"                      # require_auth 关形态必填
  shutdown:
    drain_window: "10s"                  # 场景 4；+10s ≤ 30s 进程终止预算（Validate）
  limits:                                # 准入三键（省略 = 默认 5000/1000/活跃默认；
    max_connections: 40000               #   压测显式放开到单节点目标 3.5 万 + 余量）
    max_pending_connections: 20000
    max_connects_per_second: 4000        # 全断风暴重连坡道（场景 2/7 的关键参数）
  authorizer:
    default: { history: true, history_size: 200, presence: false, recover: true, survey: false }
broker:
  type: redis
  redis: { addr: "<redis>:6379", stream_approximate: true }
cluster:
  enabled: true
  node_id: "<unique-per-node>"
  backend: redis
  hmac_key_file: /etc/messageloop/cluster-hmac.key
```

万人房 presence 场景（§3 场景 5/6）在独立房间频道上用 authorizer rules 覆盖：

```yaml
  authorizer:
    rules:
      - pattern: "prod:loadgen.presenceroom"
        presence: true                    # 场景 6；场景 5 保持 default false
        presence_batching: true           # 场景 6；场景 5 false
```

## 3. 启动顺序与 fleet 部署

1. Redis 分片就绪（独立实例，**与任何测试实例隔离**；`CONFIG GET maxmemory` 复核）。
2. 节点逐台启动，每台 `/health` 200 且 `/metrics` 可读后再启下一台。
3. LB 把全部节点入池；`curl` 经 LB 打通 WS 升级与 gRPC。
4. loadgen fleet：每台压测机并行跑 2–3 个进程，进程间按连接号段分片（负载模型不变——每个进程独立 `-namespace` 无必要，同 namespace 下 `-room-size` 一致即可）；每进程用 `-endpoints <LB-WS>,<LB-gRPC>`？**不分派**：一个进程一个 transport——WS 进程 `-endpoint ws://<lb>/ws`，gRPC 进程 `-endpoint <lb>:9090`。集群内多节点分派交 LB（生产形态），`-endpoints` 多端点键保留给「无 LB 的对等直连」形态（本地等比战役即此形态，见报告）。
5. 全量基线：`-checkpoint 5s` 常开（漂移曲线 + 崩溃防丢）；`-metrics-addr` 指向本节点或 LB 侧聚合抓取面。

## 4. 场景矩阵（全量参数 + 断言 + 预期）

> 门禁数字全部来自设计 §5.1/§7；「本机实测」列见战役报告的外推论证表（放大因子与假设显式）。

### 4.1 稳态（M2 门禁，35 万）

- 规模：10 节点 × 3.5 万；loadgen 7 进程共 `-conns 350000`、`-room-size 100`、`-pub-rate 5000`（集群 ≤ 500 万投递/s 的 1/10 校准档，全量 M6 乘 10）、`-duration 1800s`、`-ramp 2000/s`。
- 断言：R1 `seq_gaps.total == 0`、`disconnect_codes` 无 3512、`conns_active == target`；R2 每节点 30 s 窗口的 Redis 命令数 ≈ 本地会话数/1000（Redis `INFO commandstats` 30 s 差分）；R2 `messages_delivered` 增量/`messages_published` 增量 = 扇出比 ≈ 100（room-size）。
- 预期：M2 门禁「35 万稳态：每节点每 30 s Redis 命令数 ≈ 本地会话数 / 1000；Redis 命令率与连接数无关」——对照 1k 与 35 万两点的每连接命令率（本机标定表已证 1k→1 万线性，35 万点是部署环境实测位）。

### 4.2 节点 kill（M3 门禁，35 万）

- 编排：稳态在跑；`SIGKILL` 一个 3.5 万会话节点；LB 健康检查摘除（readiness 探针失败即摘）；其余节点承接重连。
- 断言：R1 全 fleet `resume_latency.p99 ≤ 30s`、`disconnect_codes` 无 3515 级联（3515 仅在准入拒绝出现，`max_connects_per_second` 放坡后应为零）、无 3503；R2 幸存节点 `server_api_rpc_total{rpc="Authenticate"}` 峰值受控（require_auth 形态记录 auth 后端 QPS 峰值与 auth_cache 命中）；R2 重连完成后 `connections_total` 回到基线。
- 预期：M3「kill 掉 3.5 万会话的节点后 resume p99 ≤ 30 s」。

### 4.3 Redis 故障转移（M2 门禁，35 万）

- 编排：稳态在跑；Redis 分片 `docker restart`（或哨兵切换，≤ 20 s 中断）。
- 断言：中断期间各节点日志无死亡清理触发（三阶段清理未执行——租约稳定窗口规则）；R2 `cluster_orphan_sessions` 恒 0；恢复后 R1 `reconnects` 补齐、无大规模 3502/3513（broker 错误不杀会话）；R2 发布恢复（published 计数续走）。
- 预期：M2「30 s Redis 中断零误判」；§1.2「故障转移 ≤ 20 s 时不误判任何节点死亡」。

### 4.4 滚动发布（M3 门禁，35 万）

- 编排：稳态在跑；逐台 `SIGTERM`（drain 四步：readiness 0 → Redirect{DRAIN}+3516 → drain_window → DrainAll 兜底 → cluster shutdown）；该节点 `/health` 503 后 LB 摘除；其余节点承接（会话 resume 原地址经 LB 重路由——Redirect{DRAIN} 的 endpoint 为空，靠 LB 重新分派）。
- 断言：R1 全 fleet `disconnect_codes` **零 3503**（3516 计数 ≈ 被排空节点会话数）；R2 被排空节点 `redirects_sent_total{reason="drain"}` ≈ 其会话数且 drain 时长 ≤ `drain_window` + 关闭宽限（节点日志四步时间戳）；R1 `conns_active` 回到基线。
- 预期：M3「滚动排空零 3503」；deployment Graceful Shutdown 的四步口径逐条对上。

### 4.5 万人房 presence=off（M4/M6 门禁）

- 规模（M6 全量形态）：单频道 1 万订阅（多节点）、200 msg/s、60 s 万人涌入（`-ramp 167/s`）；M4 35 万档先跑一次。
- 断言：R2 `messages_delivered` 增速率 ≈ 200 × 1 万 = 200 万投递/s 分摊到承载节点（单节点 ≤ 15 万/s 门禁按房内本地订阅数折算）；R1 零级联断开（无 3511/3400 风暴）、`seq_gaps == 0`；presence=off 下「presence 无孤儿」vacuous（断言面留位：`presence_failures_total` 恒 0）。
- 预期：§7「集群投递 ≤ 500 万/s、单节点 ≤ 15 万/s；零级联断开」。

### 4.6 万人房 presence=on + `presence_batching`（M4/M6 门禁）

- 规模：同 4.5 频道形态 + `presence_batching: true`（窗口 100 ms 默认）+ 60 s 万人涌入。
- 断言：R2 承载节点 5 s 窗口 `presence_batch_flush_seconds_count` 增量 ≤ 本地订阅者 × 10/s（攒批窗口倒数 × 本地订阅者——帧率门禁；flush 每窗口每频道至多一次）；R1 `presence.self_join_events == 0`、涌入后 join-leave delta == 在线成员数（churn 一轮后复测 delta 不漂移）；R2 `presence_batch_events_total` 增量 == 涌入 join 数；零级联断开。
- 预期：M4「presence 攒批频道 join 风暴单节点帧率 ≤ 本地订阅者 × 10/s」。
- 已知缺口（本机等比登记，见报告）：**批内 gen 序在客户端不可断言**——SDK `PresenceEvent` 不暴露 `OccupancyGen`（`sdks/go` 只读），该断言由 22 号单测（帧内 gen 序/逐事件等价）+ R2 帧率读数组合覆盖。

### 4.7 万人房节点死亡（M3/M6 门禁）

- 编排：4.5 形态在跑（1 万订阅分布在 ≥ 2 节点）；`SIGKILL` 承载一半订阅者的节点；LB 摘除。
- 断言：R2 幸存节点 `messageloop_recovery_publications_sum` 增速在 `cluster.resume_replay_rate` 预算内（默认见 04-cluster §14）；R1 resume p99 ≤ 30 s；R2 `session_dual_activation_seconds_count` 零增长（无双活）；R1 `seq_gaps == 0`（回放后游标连续）。
- 预期：§7「回放洪峰在 `resume_replay_rate` 预算内完成；resume p99 ≤ 30 s」。

### 4.8 双 Cell 演练（M5 门禁）

- 编排：两个 Cell（`cluster.cells` 表，ns-a → cell-a、ns-b → cell-b；键面见 deployment「Cells」）；fleet 连接对端 Cell 节点。
- **本地静态命名空间形态的注意点**（本机演练实测教训）：`require_auth` 关时连接命名空间取节点静态 `server.namespace`——两成员须**都宣告 fleet 的命名空间**（如都写 `ns-a`），fleet 拨对端才会触发 connect 检查点的 WRONG_CELL（各自写不同静态 ns 时连接归属本 Cell，只在 Subscribe 侧撞 namespace 拒绝，Redirect 不触发）。auth 代理按连接解析命名空间的形态无此限制。
- 断言：R2 `redirects_sent_total{reason="wrong_cell"}` == 连接数；客户端 3516 后 Redirect 拨转归属 Cell 并恢复（R1 `conns_established == target`）；跨 Cell resume 同样被 Redirect 回归属（kill 一 Cell 成员后其会话在归属 Cell resume）。
- 预期：M5「跨 Cell 的 resume 被 Redirect 回归属 Cell 并恢复」。本机等比演练实测：20 连接 → `wrong_cell` redirects = 20、客户端 3516×20（Redirect→3516 帧序可观测）——报告 §3 附加行。

### 4.9 M6 收口：100 万全量 + 24 h 长稳

- 100 万：35–40 节点、7 台压测机 20 进程（每进程 5 万连接，`-ramp 1000/s` 错峰 5 分钟启动）、1 Redis 分片 32 GB。先跑 §4.5/§4.6 万人房专项，再跑 24 h 稳态：
- 24 h 长稳：`-conns 1000000` 折算每进程、`-pub-rate 2000000`（集群预算的 40% 持续档）、`-churn 1`（每分钟 1% 温和 churn）、`-checkpoint 5s`。
- 漂移判据（全部从 checkpoint 曲线读）：e2e/resume p99 无上升趋势（首小时 vs 末小时中位数差 < 2×）；`disconnect_codes` 无新码出现；`conns_active` 贴基线（< 0.5% 漂移）；服务端各节点 RSS 无持续斜率（24 h 起止差 < 10%）；`cluster_orphan_sessions` 恒 0。
- 文档一致门禁随 M6 验收一并核销（S1M-20 已落六面对齐）。

### 4.10 整体替换升级演练（设计 :717-718）

预发环境用 loadgen 演练「整体替换 → 全量重连」：

1. 预发集群按生产形态跑 10 万稳态 fleet（含订阅与 presence 形态）。
2. 维护窗口：全集群停止（逐台 SIGTERM drain），Redis 数据保留（`ml:` 键面 + broker epoch 不动）。
3. 新版本二进制全集群启动；fleet 全量重连（同一批 loadgen，SDK AutoReconnect 自动恢复）。
4. 断言：R1 重连后 `reconnects` 补齐、resume 全量成功（租约/快照跨版本兼容）、`seq_gaps == 0`；R2 broker epoch 无 reset 回放（`recovery_truncated_total` 零增长）；integration 既有断言「旧格式键在场时新节点行为不变、首次连接不触发 epoch reset 回放」在此全量复现。

### 4.11 混沌分区（§7 混沌节，人工演练位）

节点与 Redis 分区（与客户端保持连通）：`iptables` 对节点 A 阻断 6379 出入站 30 s。断言：A 的发布在租约 TTL 内被 fenced（发布失败客户端可见错误，无历史写入）；租约过期后会话异地恢复（R1 resume 全量、R2 无双活）；无 Death-Cleanup 误伤存活节点（R3 清理日志仅指 A 的过期会话）。既有自动化面在 integration（分区 fenced publish、异地恢复）——全量层只做人工演练并记录。

## 5. 结果登记模板

每场景一行（执行后回填）：场景 / 日期 / 规模（节点×连接）/ R1 关键读数 / R2 关键读数 / 门禁数字 / PASS|FAIL / 执行人 / 报告链接。
