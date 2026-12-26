# S1M-15 第三方实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

依赖：S1M-05（Redirect/3516 协议面）、06（SDK retry_after，均已落）、**S1M-18（攒批默认开启/projection 批量刷新——你的树必须以 18 落地后的 main 为基；18 未落地不派发，行号 grep 重锚）**。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录（工作目录）：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **S1M-15（排空协议、命令总线应答长连接、鉴权缓存）**。唯一规格书（必须先通读再改代码）：

docs/design/tasks/s1m-15-drain-reply-connection-auth-cache.md

背景设计（只读）：docs/design/2026-12-26-million-connection-cluster.md §3.3:290-292、:304-313、:326、:440/:446、:455/:461、:478、:620/:681、:716。

## 动手前先读

- `pkg/redisbroker/cluster_command_bus.go`（`SendCommand` :505 起的每命令 `replyChannel(uuid)` + `Subscribe` + `waitForReply` :545-：604——本 PR 改稳定通道长订阅；`clusterCommandReplyPrefix` :48、`ensureCommandTimeout`/`commandTimeouts`（14 落，不动）；`recordHMACReject` 应答校验；Start/Stop 生命周期；XREADGROUP 消费面与重连纪律）
- `cmd/server/main.go`（`OnPreStop` ~:166 起的关闭次序（node.Shutdown + 各监听 Close）；关闭预算 30 s 的常量位置 :165 一带——grep 确认；`/health` 与 `node.HealthHandler` :581/:119-121）
- `internal/wire/disconnect.go`（`DisconnectServerDraining` 3516 :132-137 已有）+ `internal/wire/redirect.go`（14 号的 `ServerBusyRedirect`/`SendServerBusyRedirect` 形态——`DrainRedirect` 助手照此）
- `internal/config/config.go`（`ProxyConfig` :557-587——`AuthTimeout` :579（03 落）旁加 `auth_cache_ttl`；`ShutdownConfig` 或 server 块的 `drain_window` 键位——grep shutdown 配置形态；Validate 的预算规则段）
- `internal/proxy/http.go`（Authenticate 调用路径 + :110-112 已落的 HTTP 池参数——零改动；缓存的落位候选）+ `internal/proxy/` 其余（proxy.go/router.go/service.go——Authenticate 的接口与服务层、fail-closed 路径）
- `internal/runtime/node.go`（`Shutdown` 的既有关闭面 + `HealthHandler` 的 ready 位挂点——注意 node.go 已被 14（准入）/17（扇出）/18（攒批默认/脏集合）多轮改动，先 grep 重锚）
- `internal/session/hub.go` 的 `DrainAll`（4 号落，零改动——排空兜底调用它）
- metrics 定义处（grep `RedirectsSent\|DeliveryFailures` 所在文件——新 counter `redirects_sent_total{drain}`、`auth_cache_hits_total`、`auth_cache_misses_total`）
- 既有测试：bus 测试族（reply 通道断言——逐条转移清单）、shutdown 次序用例、proxy/auth 用例（fail-closed——03 族）、`cluster_redis_integration` 族

## 硬性约束

- 只改规格 §2-§4 范围的文件与其测试：`pkg/redisbroker/cluster_command_bus.go` + 测试、`cmd/server/{main,envconfig}.go` + 测试、`internal/config/config.go` + 测试、`internal/proxy`（http.go 与/或服务层 + 测试）、`internal/wire/redirect.go`（DRAIN 助手）+ 测试、`internal/runtime/node.go`（ready 位 + Shutdown 顺序面）+ 测试、metrics 定义处 + 测试。`go.mod` 原则上不动（singleflight 若走 `golang.org/x/sync` 需报告理由——等价自制亦可）；proto 不动；transport 不动；`internal/session` 只读（排空经既有会话关闭路径）。
- **17/18 刚落的面零改动**（非阻塞扇出/回填/阈值/攒批默认/脏集合）；`DrainAll`（hub.go）零改动；`ensureCommandTimeout`（14 面）不动；收件箱 MAXLEN 不变；HMAC 应答校验不变。
- 排空次序固定（readiness→关监听→DRAIN Redirect→3516→drain_window 等待→DrainAll 兜底→既有集群关闭）；3503 只保留 Server API 显式断开（如发现别处混用，收窄并报告）。
- 鉴权缓存：只缓存成功、键 sha256(token) 不缓存 token、失败永不缓存、fail-closed 不变、LRU 10 万、single-flight。
- 不要 `git commit` / `git push`；改动留在工作树。工作树里如有别人的在途改动照「不还原、不修改、不提交」处理。
- gofmt 你改动的文件。
- 测试命令（Redis 已在 127.0.0.1:6379；**DB 不取新号——同包顺序复用**（0-15 全占，见 S1M-17 规格 §5——同包独占号、每测 FlushDB、无 t.Parallel），报告取号与理由）：

  MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/session/... ./internal/runtime/... ./pkg/redisbroker/... ./internal/config/... ./cmd/server/... ./internal/proxy/... -count=1

  加 `go build ./...` 全绿 + `golangci-lint run` 0 issues + **`-race` 复跑**（`go test ./pkg/redisbroker/ ./internal/runtime/ ./internal/session/ -race -count=1`——主 agent 的验收电池门禁）+ 基线复跑（`go test ./pkg/redisbroker/ -run '^$' -bench BenchmarkRedisBrokerPublish -benchtime=100x`、`go test ./internal/runtime/ -run '^$' -bench BenchmarkResumeRemote -benchtime=5x`——须 MESSAGELOOP_TEST_REDIS_REQUIRED=1；不得回退）。

## 完成报告（必须交回，中文）

1. 改动文件清单（含新增）
2. 测试命令与输出尾行（原文粘贴；含 -race 复跑与基线输出行）
3. 与规格的任何偏差及理由（尤其：稳定应答通道的分发器形态（pending 表结构）与重连纪律（参照消费侧既有重连）；ready 位在 HealthHandler 的注入形态；OnPreStop 重排后的组件关闭次序（与今天逐组件对照）；关闭预算常量的确切位置与 Validate 规则的写法；DrainRedirect 助手形态；鉴权缓存的落位层（http 代理 vs 服务层）与 LRU/single-flight 的实现形态（新依赖与否及理由）；3503 的使用点核查结论与收窄范围；reply_channel metadata 变化后的既有 bus 测试等价转移清单（逐条）；DB 复用取号）
````

---

主 agent 验收提示（不随 PR 派发）：

- 应答长连接：一条订阅 + command_id 分发（并发多命令不串）；断开→在途 UNKNOWN 与今日传输失败语义一致；14 的超时面/HMAC/MAXLEN/自审全部不变。
- 排空：次序断言（ready 503 → 关监听 → 全会话 Redirect{DRAIN} 帧先于 3516）；`retry_after ∈ [0, drain_window)`；Validate 规则；DrainAll 兜底；3503 只剩 Server API。
- 鉴权缓存：TTL 内单后端调用、命中/未命中计数、失败不缓存、LRU、single-flight、fail-closed 复跑。
- 17/18 的面零改动；17 号的 B1 测试族复跑。
- 电池：五树（+proxy）suite + **-race 三包** + 双基线不回退。
- DB：不取新号，报告复用号。