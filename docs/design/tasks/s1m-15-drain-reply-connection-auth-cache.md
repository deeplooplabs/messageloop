# S1M-15 规格 — 排空协议、命令总线应答长连接、鉴权缓存

| 字段 | 值 |
| --- | --- |
| 状态 | 待实施（规格完成；**派发须在 S1M-18 验收落地后**——node.go/config/cmd 文件面重叠，串行。行号基于 `d9f7d0e`，18 落地后 grep 重锚） |
| 设计依据 | [百万并发集群设计](../2026-12-26-million-connection-cluster.md) §3.3:290-292（命令总线应答：每发送节点一条长连接、`command_id` 分发、断开→UNKNOWN、收件箱 MAXLEN 10000 不变）、§3.3:304-313（排空：SIGTERM 固定排空的四步顺序、DRAIN Redirect + 3516、`drain_window + 10 s ≤ 关闭预算` 配置校验、3503 只留给 Server API）、:326（鉴权缓存：`auth_cache_ttl` 默认 0 上限 60 s、只缓存成功、`sha256(token)` 键、single-flight、LRU 10 万、失败永不缓存、fail-closed 不变；同段 HTTP 池参数**已落**——`internal/proxy/http.go:110-112` 正是 :325 的三值，零改动）、:440/:446（配置表）、:455/:461（`redirects_sent_total{drain}`、`auth_cache_hits/misses_total`）、:478（排空语义）、:512（PR 表：0.7 人周 R2，依赖 05/06）、:620/:681（M3 门禁：滚动排空零 3503、鉴权后端峰值算术）、:716（风险行：排空窗口超预算→配置校验拒绝）、:784（文件面） |
| 依赖 | S1M-05（`ad65c2e`：`RedirectReason` DRAIN=1 已在 proto :410、`DisconnectServerDraining` 3516 已在 `wire/disconnect.go:132-137`）、06（SDK `retry_after` 处理已落——服务端排空后错峰交给客户端，服务端不再自己错峰）、11（收件箱裁剪的 Evict 由节点自审兜底——既有）、14（`takeover_timeout` 注入面——本 PR 的应答改动与其无冲突） |
| 列车 | R2（0.7 人周；文件面：`pkg/redisbroker/cluster_command_bus.go` + 测试、`cmd/server/{main,envconfig}.go` + 测试、`internal/config` + 测试、`internal/proxy`（http.go + 服务层 + 测试）、`internal/wire`（DRAIN 发送助手 + 测试）、`internal/runtime/node.go`（ready 位 + Shutdown 顺序面）+ 测试、metrics 定义处 + 测试——与 18 重叠串行） |

## 1. 问题（行号 = `d9f7d0e`，18 落地后重锚）

- **应答每命令一次订阅**：`SendCommand`（`cluster_command_bus.go:545-577`）为每条命令 `replyChannel(uuid.NewString())` + `client.Subscribe(commandCtx, replyChannel)` + `waitForReply` 逐条 drain（:604-），应答方从 `cmd.Metadata[clusterCommandReplyKey]` 读通道 PUBLISH——每命令一个 SUBSCRIBE/PUBLISH 对（RTT 与 Pub/Sub 频道开销），接管风暴里逐 resume 重复。长连接化后每命令只剩 XADD + PUBLISH。
- **SIGTERM 无排空协议**：`main.go` 的 `OnPreStop`（~:166 起）直接 `node.Shutdown()` + 各监听组件 Close——客户端看到的是突然断链：无 DRAIN 指引、无 `retry_after` 错峰、全部按旧退避盲重连 + 全量 resume（设计 :478「今天的 3503 让每次发布都丢会话」——本 PR 把 3503 语义收窄为 Server API 显式断开专用，排空一律 DRAIN+3516）。
- **鉴权无缓存**：每次 `$authenticate` 都打到后端（`:681` 的 M3 算术：3 节点滚动时鉴权后端峰值 = `max_connects_per_second × 存活节点数`——缓存把风暴压到 TTL 内一次/用户）。

## 2. 命令总线应答长连接（§3.3:290-292）

- **稳定应答通道**：每发送节点一条长订阅 `ml:cluster:cmd:reply:{sender_incarnation}`（`clusterCommandReplyPrefix` + 自身 incarnation——与今日通道同名族）；总线 `Start` 时建立**唯一一条**订阅 + 一个接收 goroutine 按 `command_id` 分发（pending 表：`command_id → 等待者`，形态由 agent 定——per-command channel 或 waiter 结构）。
- `SendCommand` 的 `cmd.Metadata[clusterCommandReplyKey]` 值从每命令 UUID 改为该**稳定通道**（应答方逻辑零改动——仍从 metadata 读通道 PUBLISH）；`waitForReply` 的等待对象改为分发器交付。
- **断开/超时语义与今天一致**：订阅断开时在途命令按 UNKNOWN 处理（今日 `cluster command reply channel closed` 的传输失败语义等价）；`commandTimeouts`/`ensureCommandTimeout`（14 落）不动；HMAC 校验逐应答不变（`recordHMACReject` 路径）。
- 收件箱 `MAXLEN`（10000）不变；被裁剪 Evict 的节点自审兜底（11 既有）不变。
- 生命周期：`Start` 建订阅与分发 goroutine；`Shutdown`/`Stop` 干净关闭（在途置 UNKNOWN）；重连（Redis 断连恢复）行为参照既有 consumer 重连纪律——agent 调查并报告。

## 3. 排空协议（§3.3:304-313）

- **四步顺序**（`OnPreStop` 重排，既有集群关闭流程为第 4 步不动）：
  1. readiness 置 0（`/health` 503——node 上的 ready 位，`HealthHandler` 读取；只加「排空中」位，health 其余语义不变）+ 关闭监听（lynx 组件既有 Close 次序——agent 调查 OnPreStop 里组件关闭的既有次序并保持）+ 停止接受新连接。
  2. 对全部会话 `Redirect{DRAIN, retry_after_ms ∈ [0, drain_window) 均匀随机}`，随即以 **3516** 关闭。帧序固定：Redirect 先、3516 后（§3.7:418 同 14 的 SERVER_BUSY 形态）；逐会话随机取值（错峰全在客户端 `retry_after`——服务端不再错峰）。发送助手落 `internal/wire`（`DrainRedirect`——形态参照 14 号的 `ServerBusyRedirect`）。
  3. 等待 `server.shutdown.drain_window`（**默认 10 s**）+ 5 s 让连接关闭，然后兜底 `DrainAll(DisconnectServerDraining)`（DrainAll 本身 4 号已落、零改动）。
  4. 既有集群关闭流程（`node.Shutdown()` 的既有面）。
- **配置**：`server.shutdown.drain_window`（duration，缺省 10 s）+ envconfig 键 + **Validate：`drain_window + 10 s ≤ 进程关闭预算（今天 30 s，`cmd/server/main.go:165` 一带——agent grep 确认预算常量与来源）`**（设计 :716：超预算直接拒绝；部署文档的宽限期限≥ `drain_window + 15 s` 属 20 号）。
- **3503 收窄**：排空路径一律不用 3503（`DisconnectDraining` 语义面核查——agent grep 今日 3503 的使用点，确认只有 Server API 显式断开在用；如有别处混用，报告并收窄）。
- 不变量：关监听先行（排空中不建新会话——14 的准入门与传输 accept 面配合）；会话注册面不动（排空走会话关闭路径，非注销路径）。

## 4. 鉴权缓存（§3.3:326）

- `proxy[].auth_cache_ttl`（duration）：**默认 0（关）**、上限 60 s（Validate）、envconfig 键。`AuthTimeout`（03 落）5 s 语义不变。
- 缓存（落位由 agent 定——http 代理的 Authenticate 路径 vs proxy 服务层——报告形态）：**只缓存成功结果**；键 `sha256(token)`（**不缓存 token 字段**——存的是派生键）；**single-flight**（并发同键合并为一次后端调用——形态：`golang.org/x/sync/singleflight` 新依赖与否由 agent 定并报告，或等价自制）；**LRU 上限 10 万条**（形态 agent 定）；**失败永不缓存**；**fail-closed 不变**（认证失败路径零改动——超时/错误仍拒绝）。
- 指标：`auth_cache_hits_total` / `auth_cache_misses_total`（:461——counter，无标签）。
- HTTP 池参数（:325）已落（`http.go:110-112`）——零改动。

## 5. 测试与验收

- **应答长连接**：分发正确性（并发多命令各自收到自己的 result——command_id 匹配）；断开→在途 UNKNOWN（与今日传输失败语义一致的断言）；超预算早断（14 的注入面配合）；HMAC 拒答路径不变；收件箱 MAXLEN 裁剪 + 自审兜底复跑（11 既有用例）；Start/Shutdown 生命周期（在途命令的收尾）。
- **排空**：次序断言（ready 位 503 → 关监听 → 全会话 `Redirect{DRAIN}` 帧先于 3516 close 帧——帧序断言参照 14 号 `requireServerBusyRedirect` 形态；`retry_after ∈ [0, drain_window)`；逐会话取值可不同）；drain_window 等待 + `DrainAll(3516)` 兜底（注入短 window）；Validate 规则（`drain_window + 10s ≤ 30s`——超限拒绝）；3503 只剩 Server API 使用。
- **鉴权缓存**：TTL 内同 token 单次后端调用（计数代理）；命中/未命中计数；失败（错误/超时）不缓存；LRU 上限；single-flight 并发合并；fail-closed 保持（03 既有用例复跑）；缓存关闭（0）时零改动路径。
- **适配面**：bus 测试族的 reply 通道形态（`reply_channel` metadata 变稳定值——既有用例断言逐条转移，报告清单）；`main.go` 关闭次序的既有测试；metrics 定义处的新 counter。
- **集成（Redis REQUIRED）**：3 节点滚动排空受控小规模——零 3503 断言（全部 3516）+ 重连错峰在各自 `retry_after` 之后（:754）；应答长连接在真实 Redis 上的断开/恢复。
- **门禁**：五树 suite + `go build ./...` + gofmt + lint 0 + **`-race` 三包**（redisbroker+runtime+session）+ 双基线不回退。
- **DB**：不取新号——同包顺序复用规则（见 [S1M-17 规格](s1m-17-nonblocking-fanout.md) §5：0-15 全占），报告取号与理由。

## 6. 非目标

- `Redirect` 的 WRONG_CELL 路径与 Cell 路由（19）；presence 攒批（22）。
- SDK 改动（06 已落——服务端发什么 SDK 已会处理）；proto / wire 常量零新增（3516/DRAIN 均已有）。
- readiness/liveness 语义重设计（只加排空 ready 位）；health 其余探针不变。
- 命令总线连接模型之外：收件箱 MAXLEN、Evict 自审、HMAC、`ensureCommandTimeout`（14 面）不变。
- `DrainAll` 并发模型（4 号落）不变；鉴权后端的并发池参数（已落）不变。
- Cell 配置与 resume 路由（19）；鉴权缓存的企业特性（TTL>60s、负缓存等——设计明确不做）。