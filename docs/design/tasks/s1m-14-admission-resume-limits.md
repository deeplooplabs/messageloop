# S1M-14 规格 — 准入控制、resume 限流与快速失败、takeover 超时

| 字段 | 值 |
| --- | --- |
| 状态 | 待实施（规格完成，立即可派发——依赖 05/06/11/13 已全部落地） |
| 设计依据 | [百万并发集群设计](../2026-12-26-million-connection-cluster.md) §3.3 resume（285-288：快速失败/`retry_after` 取值/`takeover_timeout`/并发上限/重放预算）、准入控制（294-302：三键表、超限路径）、§3.7 协议（`Redirect`/3515/6 的发送次序 :418：先 Redirect 信封，随后 Error 信封与传输关闭）、§2.1 #5/#7（鉴权挂起、无上限）、§10:814（连接期拒绝——评审 P1-12 关闭）、§7 测试（M3 风暴门禁 :620-621） |
| 依赖 | S1M-05（`ad65c2e`：`Redirect`/`RedirectReason`/3515 `DisconnectServerBusy` 已落）、06（SDK `retry_after` 处理）、11（`0ca6d84`：节点租约 TTL/存活视图）、13（`792ff8e`：resume 路径的当前形态——熔合读/接管流程） |
| 列车 | R2（0.8 人周；文件面：`internal/config` + `cmd/server` + `internal/session/client.go` + `internal/runtime` + `pkg/redisbroker/cluster_command_bus.go` + `internal/wire`——16 未碰命令总线，14 的面全空闲） |

## 1. 问题（行号 = 当前树 `df2bab8`）

- **无准入控制**：除 04 落的 `server.limits.max_connections`（已认证连接上限，0=不限）与 `MaxConnectionsPerUser` 外，无认证前上限、无新建速率上限——单节点可以被连接风暴压垮（§2.1 #7；§10:814 要修的评审 P1-12）。
- **接管命令超时 5 s**：`defaultCommandTimeout = 5s`（`pkg/redisbroker/cluster_command_bus.go:58`）——死主接管等满 5 s 才失败；resume 风暴时每个死主会话都挂满。
- **接管失败无快速失败指引**：`resumeRemoteSession` 的接管失败分支（`cluster_resume.go` 的 takeover 失败/UNKNOWN 路径）返回普通错误——客户端按旧退避盲重连，无 `retry_after`、无 3515。
- **无 resume 并发上限**：节点死时全部死主会话同时开跑接管+恢复——本地资源被打爆。
- **无回放速率预算**：`streamRecoveries` 的回放不受节点级速率约束——恢复风暴时历史回放挤占投递预算（2.1 #20 只给了单请求上限）。

## 2. 准入控制（§3.3:294-302、§10:814）

**键（`server.limits.*`）**：

| 键 | 默认 | 作用域 |
| --- | --- | --- |
| `max_connections` | 0（不限） | 每节点已认证连接总数（04 已落——本 PR 只接拒绝路径） |
| `max_pending_connections` | 5000 | 每节点已完成传输握手、尚未收到 Connected 的连接 |
| `max_connects_per_second` | 1000 | 每节点新连接的令牌桶 |

**超限处理（两键同路径）**：握手完成后发 `Redirect{SERVER_BUSY, retry_after_ms = 1–5 s 随机}`，随后 `Error`（3515 `DisconnectServerBusy`）信封与传输关闭——**次序固定**（§3.7:418：先 `Redirect` 提供参数，后 `Error` 提供码）。`max_connections` 的拒绝路径同形态（04 落了上限计数、未落 Redirect 指引——一并接上）。

**挂点（形态由 agent 定，报告说明）**：pending 计数覆盖「传输握手完成 → Connected 发出」窗口（`handleConnect` 的成功路径递减、关闭路径兜底递减）；令牌桶在传输接入入口（四个传输的 accept→`NewClient` 路径——建议经 session 的 Runtime 面注入一个准入门（`Admit`/计数释放），由 nodeRuntime 桥到 Node 级实现；拒绝时不建 Session）。挂点不变式：超限拒绝**永远发生在认证与接管之前**（不消耗鉴权后端、不动集群状态）；0 = 不限的语义三键一致。

## 3. resume 限流与快速失败（§3.3:285-288）

- **`cluster.takeover_timeout` 默认 2 s**（现 `defaultCommandTimeout` 5 s——`cluster_command_bus.go:58/:848-852` 的 `ensureCommandTimeout` 改为可注入；命令总线的其余面零改动）。仅管接管命令（`ClusterCommandTakeover`/Evict 类）——其他命令类型维持各自预算（如无则同 2 s 取值——**agent 定并报告**）。
- **死主接管失败快速失败**：`resumeRemoteSession` 的接管失败分支（含死主绕过前的显式失败与 UNKNOWN）在返回失败时改发 `Redirect{SERVER_BUSY, retry_after_ms}` + 3515。**`retry_after` 取值**（§285）：旧主节点租约剩余时间（`GetNodeLease` 的 `ExpiresAt − now`）< `node_lease_ttl / 2`（已漏续期）→ 剩余 + 1 s；否则 2 s。UNKNOWN（传输失败/超时）同样走快速失败（不再等满回滚）——**回滚与 UNKNOWN 规则的既有语义除返回形态外零改动**。
- **`cluster.max_concurrent_resumes` 默认 2000**：节点级并发槽，覆盖**从读取租约到恢复订阅完成**的全过程（`resumeRemoteSession` + restore + recovery 的整窗）。超出 → `Redirect{SERVER_BUSY, retry_after_ms = 1–5 s 随机}` + 3515 立即拒绝（本地无状态建立——不取租约、不发接管）。拿不到预算的等待（在自己的并发名额内——槽的获取阻塞在 connect 的预算点上）。
- **`cluster.resume_replay_rate` 默认 5 万条/s**：所有回放共享的节点级速率预算（Node 级共享限速器，形态照 `publishLimiter` 的 `rate.Limiter` 家族——无新依赖）；`recoverSubscription` 的逐条 `Send` 之间获取预算；拿不到的回放阻塞等待（占用自己的并发槽——与上一条一致）。`MaxRecoveredPublications`（1000，单请求）不变。
- 拒绝路径复用 §2 的信封次序（Redirect → Error(3515) → 传输关闭）。

## 4. 配置与接线

- `ClusterConfig` 新键：`takeover_timeout`（默认 2 s）、`max_concurrent_resumes`（默认 2000）、`resume_replay_rate`（默认 50000）；`Limits` 新键：`max_pending_connections`（默认 5000）、`max_connects_per_second`（默认 1000）。string/int 解析 + Validate ≥0/正 + envconfig 清单 + 测试用例（照 10/11 形态）。
- **全链路注入**（10/11 的教训）：`cmd/server/main.go`——命令总线超时（构造参数/注入函数——`pkg/redisbroker` 构造面）、Node 的并发槽/重放预算、准入门的 limits——**逐项列入文件清单，不留「解析不生效」**。
- `internal/wire`：`Redirect{SERVER_BUSY}` + 3515 的发送助手（次序固定：两信封先于传输关闭）——helper 落位与形态由 agent 定（`internal/wire/disconnect.go` 已有 3515 常量）。

## 5. 测试与验收

- 单元：令牌桶准入（超速率→拒绝、桶恢复→放行）；pending 计数窗口（握手完→Connected 前 +1、Connected 后 −1、中途关闭兜底 −1）；`max_connections`/`max_pending` 两上限的拒绝路径（`Redirect.retry_after` ∈1–5 s、3515、次序：两信封先于关闭——帧序断言）；三键 0=不限。
- resume：并发槽（2000 槽满→立即 3515+随机 retry_after、不取租约零集群副作用——Redis 断言零写；槽释放后等待者入槽）；快速失败 `retry_after` 三分支（剩余 < TTL/2 → 剩余+1 s、≥ → 2 s、UNKNOWN 同路径）；`takeover_timeout` 2 s 生效（注入慢 Evict——超时早于 5 s）；重放预算（满速回放节点级 ≤ rate、单请求 1000 上限不变）。
- 集成（Redis REQUIRED，新 DB 从 0-2 取号——**3-7 已满，报告取号**）：死主接管失败（Evict 显式失败 + 超时两路）→ 客户端收到 `Redirect{SERVER_BUSY}` + 3515 + `retry_after` 按租约剩余；3 节点 kill 场景下并发槽与重放预算的联合行为（受控并发注入——小规模）。
- 既有测试适配面：接管失败路径的返回形态断言（普通错误→3515 快速失败——断言属性转移）；`defaultCommandTimeout` 常量断言（5 s→注入 2 s）；命令总线超时族用例（预算注入后的等价复跑）。
- 门禁：`MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./pkg/redisbroker/... ./internal/runtime/... ./internal/session/... ./internal/config/... ./cmd/server/... -count=1`；`go build ./...`；gofmt；lint 0；**`-race` 三包复跑**（`pkg/redisbroker`+`internal/runtime`+`internal/session`——验收电池门禁）；基线复跑（`BenchmarkRedisBrokerPublish -benchtime=100x`、`BenchmarkResumeRemote -benchtime=5x`）。

## 6. 非目标

- 排空协议与命令总线应答长连接（每发送节点一条）——S1M-15（§3.3:290-292；命令总线的连接模型不在本 PR 改——只注入超时）。
- `Redirect` 的其他 reason 路径（DRAIN 3516——15；WRONG_CELL——19）。
- 鉴权缓存（`auth_cache_ttl`——15）；`auth_timeout`（03 已落）。
- Cell 配置与 resume 路由——S1M-19；presence 攒批——22。
- 3503 的语义变化（保持 Server API 显式断开专用）；`MaxRecoveredPublications` 调整（不变——1000）。
- 回放预算的集群级共享（节点级即可——设计 :288「所有回放共享」读作本节点共享）。