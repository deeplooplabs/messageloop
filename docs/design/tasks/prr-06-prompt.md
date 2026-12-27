# PRR-06 实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

依赖：PRR-02 与 PRR-05（都必须已落地并验收；本 PR 在它们的 `client.go` / `node.go` 基础上改）。与 PRR-07 串行：本 PR 先，未验收前不派发 07。行号以派发时的 `main` 为准，规格里的行号是 PRR-01 时代的锚，一律 grep 重锚。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录（工作目录）：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **PRR-06（代理钩子显式身份、独立方法名、HTTP 方法判别与鉴权请求头）**。唯一规格书（必须先通读再动手）：

docs/design/tasks/prr-06-proxy-identity.md

背景设计（只读，按编号查）：docs/design/2026-12-26-protocol-release-review.md 的 P0-5、P0-6、P2-10（headers 与 query）、P2-12 与 §10 的 D6、D7。

规格与本提示冲突时以规格为准。proto 的字段形状以规格 §2 的草案为准（字段号可以按草案，也可以等价微调，报告里说明）。

## 动手前先读

- `proto/messageloop/proxy/v2/proxy.proto` 全文（当前形态）。
- `internal/proxy/proxy.go`：四个钩子的 ProxyRequest 类型与 ToProto/FromProto（:449-560 一带）、`AuthenticateProxyRequest`（:327-333）；`Proxy` 接口（:20 起）。
- `internal/proxy/service.go`（ServiceProxy 九个方法的透传形态）、`http.go`（九个 POST 与 `doRequest` 的调试日志 :449-461）、`auth_cache.go`（键 sha256(token)——零改动，读一遍确认别碰）、`router.go`（最具体者胜的 Match；方法只是字符串，无需改）。
- `internal/session/client.go`：`SystemMethodAuthenticate`（:372 一带）、鉴权路径（:500-580 一带）、`OnConnected` 调用（:848-854 一带）、`OnSubscribed`/`OnUnsubscribed`（:1691-1697、:1778-1785 一带）、SubscribeAcl/PublishAcl 的路由调用（:1236、:1848 一带——方法名不变）。
- `internal/session/session.go:727-745`（OnDisconnected 调用与 5 s 超时）。
- `internal/session/transport.go`（Transport 接口；新增可选接口放这里）。
- `pkg/transport/ws/`：`handler.go` 的 `ServeHTTP`（升级请求在手）与传输适配器（headers/query 的捕获与持有）。
- `protocol/proxyserver/`：`server.go`、`handler.go`、`mux.go`、测试；`sdks/go/example/proxyserver/main.go`；`_examples/chatroom/cmd/backend/main.go`。
- 十三个含 Proxy 替身的测试文件（规格文件面列出，grep `OnConnectedProxyRequest\|OnSubscribed(\|OnDisconnected(` 重锚）。

## 硬性约束

- 只改规格文件面列出的文件与测试。`docs/**`、`README.md`、两套 SDK 的客户端面、`internal/stream`、`pkg/redisbroker`、`internal/serverapi`（除 auth_test.go 的替身编译面）一律不动。
- 路由方法名的语义边界：SubscribeAcl 仍是 `"subscribe"`、PublishAcl 仍是 `"publish"`、鉴权仍是 `"$authenticate"`；只有四个钩子换成 `"$on_*"`。钩子的接收方拓扑不变（OnConnected 发鉴权代理；其余按频道找路由）。
- 鉴权缓存、代理路由器、gRPC ServiceProxy 的连接管理零改动。
- WS 之外不实现 RequestMetadata（gRPC/QUIC/KCP 不动）。
- 生成纪律：最多 2 次 `buf generate`，proto 全改完、`buf lint` 0 之后跑第一次；不带 `--path`、不带 `--clean`。
- 不要 `git commit` / `git push`；改动留在工作树。工作树里 `docs/design/` 的在途文档照「不还原、不修改、不提交」处理。临时文件只放 `/tmp`。
- gofmt 你改动的 Go 文件。
- 测试命令（Redis 已在 127.0.0.1:6379；DB 不取新号；凡用到 Redis 的 go test 命令包在 `flock -w 3600 /tmp/messageloop-campaign.lock -- ` 里执行）：

  flock -w 3600 /tmp/messageloop-campaign.lock env MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/proxy/... ./internal/session/... ./internal/runtime/... ./internal/serverapi/... ./pkg/transport/... -count=1
  (cd protocol/proxyserver && go test -race ./...)
  go build ./... && go vet ./...
  (cd protocol && go build ./... && go vet ./...)
  (cd sdks/go && go build ./... && go vet ./...)
  (cd _examples/chatroom && go build ./...)
  (cd sdks/ts && npx tsc --noEmit)
  buf lint
  golangci-lint run

## 完成报告（必须交回，中文）

1. 改动文件清单（含重新生成的产物清单与 `git diff --stat` 尾行）。
2. `buf generate` 执行次数与是否遇到 429。
3. 上面每条命令的输出尾行（原文粘贴）。
4. 对外事实变化清单（供 PRR-15 写文档）：钩子请求的新字段形状、`$on_*` 方法名、HTTP 路径后缀表、AuthenticateRequest 的 headers/query 及其在各传输上的取值、钩子触发时机的不对称现状（照实陈述，供文档化）。
5. 与规格的任何偏差及理由（尤其：字段号最终取值、WS 适配器捕获 headers/query 的实现形态、重复头取首值的处理、路径拼接归一、示例后端的改动面）。
6. 删除或改写的既有测试断言逐条列出（原断言、新断言、理由）。
````

---

主 agent 验收提示（不随 PR 派发）：

- 范围对照规格文件面；`internal/stream`、`pkg/redisbroker`、`docs/**` 不得有改动。
- 自跑：flock 五包 `-count=1` + proxyserver `-race` + `-race` 三包 + 三模块 build + tsc + `buf lint` + `mise run lint`；`buf generate` 漂移复查（额度内）。
- 抽查：OnConnected 的 `user_id` 来自鉴权而非 `connect.client_id`；`method: "subscribe"` 路由不再收 OnSubscribed 而 `"*"` 仍收；OnDisconnected 带码与原因；九个路径后缀；auth_cache 键未动；`git grep 'Username'` 在 internal/proxy 与钩子调用点清零。
