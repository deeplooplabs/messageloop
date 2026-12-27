# MIG-M2 第三方实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

规格：docs/design/2026-12-27-lynx-to-igniti-migration.md §3.2。**前置：MIG-M1 已落地（工作树无 lynxland/x/log import）；igniti tag 已发布**（v0.2.0 系，GOPRIVATE 已配好可直接 go get）。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录（工作目录）：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **MIG-M2：registry 类型切换——internal 层从 lynxland/contrib/registry(-redis) 切到 deeplooplabs/igniti/contrib/registry(-redis)**。规格书（必须先通读再改代码）：

docs/design/2026-12-27-lynx-to-igniti-migration.md §3.2

igniti 侧终稿源码（只读对照，本机已可 go get）：

- /home/qiulin/workspace/deeplooplabs/igniti/contrib/registry/（registry.go 模型、resolver.go、picker.go、watcher.go、memory.go）
- /home/qiulin/workspace/deeplooplabs/igniti/contrib/registry-redis/redis.go

## 对接契约（igniti API 终稿，与 lynx 的差异点全部标出——一字不差）

```go
import (
    "github.com/deeplooplabs/igniti/contrib/registry"            // 包名 registry
    registryredis "github.com/deeplooplabs/igniti/contrib/registry-redis" // 包名 registryredis，别名保持
)

// 模型（与 lynx 差异：Endpoint.Address→Addr；Instance 新增 Endpoints/Status）
registry.Endpoint{Protocol string, Addr string}                  // ★ lynx 叫 Address——所有读端点地址处改名
registry.Instance{ID, Name, Addr, Metadata map[string]string, Endpoints []Endpoint, Status Status}
registry.StatusPassing / StatusWarning / StatusCritical / StatusUnknown   // ★ Status 零值=Unknown，默认 Filter 会被过滤！
registry.Filter{Protocol string, IncludeUnhealthy bool}
registry.MatchFilter(f, inst)、registry.EndpointOf(inst, protocol) // EndpointOf 无匹配→ErrNoInstance（不回退 Addr——裁定 A）
registry.ProtocolGRPC / ProtocolHTTP / ProtocolHTTPS
registry.ErrBadName / ErrNotRegistered / ErrNoInstance / ErrResolverClosed / ErrClosed

// 解析栈（★ NewResolver 双返回值）
r, err := registry.NewResolver(disc, opts...)                    // lynx 是单返回；错误处理新增
resolver.GetAll(ctx, name, filter) / Get(ctx, name, filter) / Subscribe(name, filter) / Close()

// Picker（签名同 lynx）
registry.Picker / registry.KeyedPicker
registry.RandomPicker() / registry.RoundRobinPicker() / registry.RendezvousPicker()

// 后端接口（★ lynx Registry → igniti Backend；方法签名改为整 Instance）
registry.Backend{ Register(ctx, inst) / Heartbeat(ctx, inst) / Deregister(ctx, inst) }  // lynx 是 (name, id)
registry.Discovery{ List(ctx, service) / Watch(ctx, service) }   // lynx GetService(ctx, name, filter) → List 无 filter
registry.Watcher{ Next(ctx) / Close() }                          // lynx Stop() → Close()

// Redis 后端
registryredis.New(client redis.UniversalClient, opts...) *Client // 实现 Backend + Discovery；Close 不关注入的 client
registryredis.WithKeyPrefix(p) / WithTTL(ttl)                    // 默认前缀 igniti/registry/（lynx 是 lynx/registry/——行为差异，报告注明）
```

## 改动面（行号基于基线 907daba，grep 重锚）

1. `internal/proxy/service.go`：`Picker/KeyedPicker/Rendezvous/RoundRobin/Random`、`Filter{ProtocolGRPC}`、`Instance/Endpoint` 全部换 igniti 符号（:54,57 接口字段；:109-114 路由策略 switch；:352 `resolver.GetAll`）；**Endpoint.Address→Addr 改名处**；resolver 字段类型 `*registry.Resolver`。
2. `internal/registryhttp/registryhttp.go`：`Registry` 接口参数→igniti `Backend`（**调用点签名 (name,id)→(ctx,inst)**）；`Discovery/Watcher/Instance/Endpoint/Status/MatchFilter/EndpointOf`、`ErrBadName/ErrNotRegistered/ErrNoInstance` 换 igniti；JSON 序列化字段随 Instance 结构自动变化（对外 API 字段名核对——报告列出差异）。
3. `internal/runtime/node.go`（SetupProxy/createProxy ~:1134,1169）：`*registry.Resolver` 参数类型换 igniti。
4. `cmd/server/main.go`（**只动类型相关行，bootstrap 结构不动——那是 M3**）：`newRegistryResolver`（~:423-471）返回类型换 igniti；`registry.NewResolver(disc)` 双返回值处理；`registryredis.New` import 路径换。
5. `go.mod`：`go get github.com/deeplooplabs/igniti/contrib/registry@v0.2.0 github.com/deeplooplabs/igniti/contrib/registry-redis@v0.1.0`；**lynx/contrib/registry 与 lynx/contrib/registry-redis 两条 require 经 tidy 消失**（lynx 根 + lynx/contrib/zap 保留——M3 才动）。
6. 测试同步：`internal/proxy/service_test.go`、`service_redis_test.go`（WithTTL 用例）、`internal/registryhttp/{registryhttp_test,integration_redis_test}.go`、`internal/runtime/node_test.go`（~:605-606 `registry.NewMemory()` + `NewResolver` 双返回）。**所有手工构造 Instance 的测试必须显式设 `Status: registry.StatusPassing`**——零值 Unknown 会被默认 Filter 过滤掉，表现为「实例神秘消失」。
7. ★ 测试里注册用的 Instance 若要被 gRPC 端点过滤命中，用 `Endpoints: []registry.Endpoint{{Protocol: registry.ProtocolGRPC, Addr: "..."}}` 构造（EndpointOf 裁定 A：不回退 Addr）。

## 硬性约束

- 只改上述文件面 + go.mod/go.sum；`cmd/server` 除 newRegistryResolver 相关行外不动；transport/session/config 全部不动。
- **registryhttp 对外 HTTP JSON 字段名变化要在报告逐一列出**（Instance 增 endpoints/status 字段属增量；既有字段名如有变化需说明）。
- 行为语义保持：路由选择、Rendezvous 键、心跳/注销时序、三层 teardown（resolver→disc→client，main.go 注释里「caller-built client」契约不变）。
- 在途未提交文件（cmd/loadgen 等，另一会话 S1M-21 工作）**不还原、不修改、不提交**。
- 不要 `git commit` / `git push`；改动留在工作树。
- gofmt；`golangci-lint run` 0 issues。
- 测试（Redis 在 127.0.0.1:6379）：

  go build ./... && MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./... -count=1

  go test -race ./internal/runtime/... ./pkg/redisbroker/... ./internal/channel/... -count=1

  （-race 三包约 5-6 分钟。）

## 完成报告（必须交回，中文）

1. 改动文件清单（含 go.mod require 变化前后）
2. registryhttp 对外 JSON 字段差异表（旧→新/新增）
3. 测试命令与输出尾行（原文粘贴，含 -race 三包）
4. 任何偏差及理由（尤其：EndpointOf 无匹配的行为出现在哪些调用点、Status 默认过滤的处理、内存后端测试的构造形态、lynx→igniti 符号映射中发现的清单外差异）
````

---

主 agent 验收提示（不随 PR 派发）：

- `grep -rl lynxland/contrib/registry` 为空；go.mod 无 lynx registry 两 require、igniti 两条进 require（v0.2.0/v0.1.0）。
- 测试 Instance 全部显式 StatusPassing（抽查）；EndpointOf 不回退路径有真实命中。
- registryhttp 集成（真实 Redis）：目录 API 读写往返 + service-type proxy Rendezvous 按键定向。
- -race 三包 + 全量绿；cmd/loadgen 零触碰。
