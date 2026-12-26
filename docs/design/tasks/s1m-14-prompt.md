# S1M-14 第三方实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

依赖：S1M-05（Redirect/3515 协议面，`ad65c2e`）、06（SDK retry_after）、11（节点租约 TTL/存活视图，`0ca6d84`）、13（resume 路径现状：熔合读/接管流程，`792ff8e`）全部落地——你的树以 `df2bab8` 为基，行号先 grep 重锚。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录（工作目录）：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **S1M-14（准入控制、resume 限流与快速失败、takeover 超时）**。唯一规格书（必须先通读再改代码）：

docs/design/tasks/s1m-14-admission-resume-limits.md

背景设计（只读）：docs/design/2026-12-26-million-connection-cluster.md §3.3（285-302）、§3.7（发送次序 :418）、§10:814、§7（620-621 M3 门禁）。

## 动手前先读

- `internal/session/client.go`（`handleConnect` :306 起——认证→resume→`finishConnect` :541/:577 的窗口：pending 计数与并发槽的挂点；`SystemMethodAuthenticate` :303）
- `internal/runtime/cluster_resume.go`（`resumeRemoteSession`——接管失败分支（takeover 失败/UNKNOWN/回滚）与死主绕过：快速失败改发 3515+retry_after 的落点；`GetNodeLease` 租约剩余的读取）
- `internal/runtime/cluster_state.go` + `node.go`（`DefaultNodeLeaseTTL`（11 落的 20 s）——retry_after 取值的 TTL/2 分母；Node 级共享限速器的形态参照：`publishLimiter`（`rate.Limiter` 已有依赖）；`MaxRecoveredPublications`——`defaults.go:17` 不变）
- `internal/runtime/recover.go`（`recoverSubscription` 的逐条 Send 循环——重放预算的获取点；13 刚落的三值模型/回归行为不动）
- `pkg/redisbroker/cluster_command_bus.go`（`defaultCommandTimeout` :58、`ensureCommandTimeout` :848-852——2 s 注入点；其余零改动）
- `internal/wire/disconnect.go`（`DisconnectServerBusy` 3515 :125-129 已有；`Redirect` 信封的编码与发送次序：先 Redirect 后 Error 再关传输——helper 的落位）
- `internal/config/config.go`（`Limits` :271-276 形态——新键照加；Validate；0=不限语义一致性）+ `cmd/server/envconfig.go` + `cmd/server/main.go`（命令总线构造/Node 接线区——全链路注入）
- 上述文件的既有测试（接管失败路径断言、命令总线超时族——适配面）+ `pkg/transport` 各传输的 accept→`NewClient` 路径（准入门注入的形态调查）

## 硬性约束

- 只改规格 §2-§4 范围的文件与其测试：`internal/session/client.go`（准入/并发槽挂点 + fake 同步）、`internal/session/runtime.go`（Runtime 面如需准入门）+ `fake_runtime_test.go`、`internal/runtime/{cluster_resume,cluster_state,node,session_runtime?}.go`（快速失败/槽/预算/接线的落位）+ `recover.go`（预算获取点，13 的三值模型零改动）、`pkg/redisbroker/cluster_command_bus.go`（仅超时注入）、`internal/wire/`（发送助手）、`internal/config/config.go`、`cmd/server/envconfig.go`、`cmd/server/main.go` + 测试文件。`go.mod` 不动（`golang.org/x/time/rate` 已有——无新依赖，Dockerfile 面无涉）。
- 规格 §6 非目标之外一件不做（尤其：不动命令总线的连接模型/应答长连接——15；不做 DRAIN/WRONG_CELL 路径——15/19；不动鉴权缓存——15；不动 13 的三值恢复/回归行为；`MaxRecoveredPublications` 不变；3503 语义不动）。
- 超限拒绝永远发生在认证与接管之前（不消耗鉴权后端、不动集群状态）；0=不限三键一致；两信封次序固定（Redirect → Error(3515) → 传输关闭）。
- 并发槽覆盖「读取租约→恢复订阅完成」整窗（`resumeRemoteSession`+restore+recovery）；拒槽者零集群副作用（Redis 断言零写）。
- 快速失败只改返回形态（回滚/UNKNOWN/死主绕过的既有规则除返回形态外零改动——11/10 的语义面）。
- 既有测试改动仅限规格 §5 适配面；断言属性等价转移（普通错误→3515+retry_after）。
- 不要 `git commit` / `git push`；改动留在工作树。工作树里如有别人的在途改动（当前应无）照「不还原、不修改、不提交」处理。
- gofmt 你改动的文件。
- 测试命令（Redis 已在 127.0.0.1:6379；新测试 DB 从 **0-2** 取号——**3-7 已满，报告取号**）：

  MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./pkg/redisbroker/... ./internal/runtime/... ./internal/session/... ./internal/config/... ./cmd/server/... -count=1

  加 `go build ./...` 全绿 + `golangci-lint run` 0 issues + **`-race` 复跑**（`go test ./pkg/redisbroker/ ./internal/runtime/ ./internal/session/ -race -count=1`——主 agent 验收电池门禁）+ 基线复跑（`go test ./pkg/redisbroker/ -run '^$' -bench BenchmarkRedisBrokerPublish -benchtime=100x`、`go test ./internal/runtime/ -run '^$' -bench BenchmarkResumeRemote -benchtime=5x`——须 MESSAGELOOP_TEST_REDIS_REQUIRED=1）。

## 完成报告（必须交回，中文）

1. 改动文件清单（含新增）
2. 测试命令与输出尾行（原文粘贴；含 -race 复跑与基线输出行）
3. 与规格的任何偏差及理由（尤其：准入门的最终形态（Runtime 面注入 vs 传输层注入）与 pending 计数窗口的实现；并发槽的释放路径（recovery 完成点）；重放预算的限速器形态与获取粒度（逐条 vs 批段）；命令总线超时注入的构造面（哪些命令类型受管）；reject helper 的落位；`internal/wire` 的改动程度；新测试 DB 取号；快速失败分支的覆盖清单）
````

---

主 agent 验收提示（不随 PR 派发）：

- 准入：令牌桶/pending 窗口计数（握手→Connected，中途关闭兜底）/0=不限三键一致/超限零集群副作用（认证前）。
- 拒绝路径帧序：Redirect → Error(3515) → 传输关闭（次序断言）；retry_after ∈1–5 s 随机。
- resume：`takeover_timeout` 2 s 注入生效（命令总线其余零改动）；快速失败 retry_after 三分支（<TTL/2→剩余+1s、≥→2s、UNKNOWN 同路径）；并发槽整窗覆盖 + 拒槽零 Redis 写；重放预算节点级共享 + 单请求 1000 不变。
- 13 的三值恢复零改动；3503/`MaxRecoveredPublications` 不动；命令总线连接模型不动（15 的面）。
- 电池：五树套件 + **`-race` 三包** + 基线——必跑（13 的教训）。
- 基线不回退。