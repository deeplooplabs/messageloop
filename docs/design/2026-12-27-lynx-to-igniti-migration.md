# lynx → igniti 基础框架迁移设计

| 字段 | 值 |
| --- | --- |
| 状态 | 已实现（2026-12-27 当日完成：igniti I1/I2/I3 已打 tag 发布（v0.2.0 系），messageloop M1 `d715e4d` / M2 `0df8f3d` / M3 `c124b12` / M4 `dd0f855` 已落 main；终验全绿、全仓 lynxland 零残留。2026-12-28 跟进升级 contrib 至 `builtin v0.2.1` / `config v0.2.0` / `registry v0.3.0` / `registry-redis v0.2.0`（根 `v0.2.0` 不变，`contrib/clock` 并入 `builtin/clock` 移除独立依赖），§6.1b 指针 env 技术债已按预定路线收敛；仅余日志 shim §6.1 与若干观察项） |
| 设计依据 | [igniti MIGRATION.md](../../../igniti/docs/MIGRATION.md)（官方 lynx→igniti 映射与桥接边界）、[COVERAGE.md](../../../igniti/docs/COVERAGE.md)（§8 模块落地状态：registry 外部后端与客户端 resolver/picker 未实现）、[CONFIG.md](../../../igniti/docs/CONFIG.md)（逐字段 `env:` tag）；lynx v1.21.0 源码（module cache）；本仓库 2026-12-27 全量盘点（45 文件 / 5 模块 / ~279 调用点 / ~90 env 键） |
| 依赖 | igniti 本地 clone `~/workspace/deeplooplabs/igniti`（main，无 tag，未被消费过）；M0 前置 = S1M-22 与协议评审文档已落 main（2026-12-27 完成） |
| 列车 | igniti 2 PR（I1/I2，可并行）+ 发布 tag；messageloop 4 PR（M1 可与 igniti 并行；M2 依赖 I1/I2+tag；M3 依赖 M2；M4 收尾） |

## 0. 背景与拍板记录

messageloop 根模块依赖 5 个 lynxland 模块（`go.mod:15-19`：`lynx`、`lynx/contrib/registry`、`lynx/contrib/registry-redis`、`lynx/contrib/zap`、`x`，均 v1.21.0/v0.2.0）。`github.com/deeplooplabs/igniti` 是 lynx 的官方继任者（其 README 自述「lynx 的继任者」），核心为 `Unit/Closer/Health/Event/Run` + 10 个选项，contrib 承载外围。**除本文所列缺口外，igniti 已覆盖 messageloop 用到的全部 lynx 能力**（messageloop 不用 eventbus、cluster contrib、schedule、messaging——集群自建于 Redis 之上）。

2026-12-27 拍板（本设计的输入，不再重议）：

| # | 议题 | 裁定 |
| --- | --- | --- |
| D1 | 依赖接入 | igniti 补齐缺口后**打 module tag 发布**，messageloop 正常 require（与消费 lynxland 同机制）；本地开发用 `.gitignore` 已忽略的 `go.work`（`.gitignore:24-25`）指向 clone |
| D2 | 日志迁移 | **先留内部 shim**（§3.1）：`internal/log` 原样复刻 `x/log`，36 文件仅换 import，零结构改动；zap 后端保留（slog-zap 直接构建），日志格式不变。构造期注入 + ignitilog attrs 是记录在案的后续技术债（§6.1） |
| D3 | 缺口归属 | **缺口在 igniti 仓库补齐**（§2），不在 messageloop 绕 |
| D4 | 实施流程 | 本文档逐行评审 → 批准后子代理按 PR 实施（不相交文件集可并行） |
| D5 | igniti 模块命名 | igniti `contrib/basics` 更名 `contrib/builtin`（PR-I3，2026-12-27 补充拍板；与 I1/I2 串行——共享 go.work 与文档面；首版 tag 直接落 builtin，无历史包名负担） |

盘点口径（迁移面，行号基于 2026-12-27 工作树基线 `907daba`——已含 S1M-19/20/22；S1M-21 loadgen 在途未计入，实施时 grep 重锚）：

- `x/log`：36 文件，~279 调用点（WarnContext 155 / ErrorContext 44 / InfoContext 43 / DebugContext 26 / FromContext 7 / Context 4）。
- `lynx` 根包：8 文件——`cmd/server/main.go`（Runner/App/OnPreStart/OnPreStop/Register 全部接线）、`cmd/server/runtime.go`（`[]lynx.Service`）、4 个 transport `server.go`（`lynx.Service` 实现，`var _ lynx.Service` 断言）、`cmd/server/envconfig.go`（ConfigSource/DefaultBindConfigFunc）。
- `lynx/server/http`：`main.go:612,631` admin 组件（`lynxhttp.NewServer`）。
- `lynx/contrib/zap`：仅 `main.go:238` `WithLoggerProvider(zap.NewLogger)`（slog.Default 的设置点）。
- `lynx/contrib/registry`：9 文件（`internal/proxy/service.go`、`internal/registryhttp`、`internal/runtime/node.go:1134,1169`、`cmd/server/main.go` + 测试）。
- `lynx/contrib/registry-redis`：3 文件（`registryredis.New/WithKeyPrefix/WithTTL`）。
- `x/encoding/json`：仅 `pkg/transport/ws/handler_test.go:8,115`。
- 非代码：`Dockerfile:29-31`（buildinfo ldflags）、`mise.toml:11,13,22-32`（upgrade-lynx）、`AGENTS.md:70`、`CLAUDE.md:54,147,201`、`.github/copilot-instructions.md:50`、`docs/developer/{01,02,03,05,06}` 共 ~10 处。

## 1. 依赖与版本

### 1.1 igniti 侧 tag（D1）

igniti 推 main 后打 tag（子目录模块按 Go 惯例 `<dir>/<version>`，与 lynxland 现行机制一致）：

| 模块 | tag | 说明 |
| --- | --- | --- |
| `github.com/deeplooplabs/igniti`（root） | `v0.2.0` | 核心不变；版本推进表达「首个外部消费者」 |
| `contrib/builtin` | `contrib/builtin/v0.1.0` | log/http/health/ordered/debug/wire；模块由 `contrib/basics` 更名而来（PR-I3，D5——代码零改动，路径/module path/引用方/docs 同步） |
| `contrib/config` | `contrib/config/v0.1.0` | 不改 |
| `contrib/registry` | `contrib/registry/v0.2.0` | PR-I1 扩展（endpoint 模型 + Resolver + Picker） |
| `contrib/registry-redis` | `contrib/registry-redis/v0.1.0` | PR-I2 新模块 |

发布注意：GOPRIVATE/GONOSUMDB 与 lynxland 相同配置（团队既有私有模块消费路径，`go.sum` 语义照旧）；tag 只增不改（与 [模块改名记](module-path-rename-scope) 的发布纪律一致）。

### 1.2 messageloop go.mod 变更

- 删除：5 个 lynxland require + 对应 go.sum 条目。
- 新增：`github.com/deeplooplabs/igniti v0.2.0`、`contrib/builtin v0.1.0`（admin http unit）、`contrib/config v0.1.0`、`contrib/registry v0.2.0`、`contrib/registry-redis v0.1.0`。
- 转直接依赖：`go.uber.org/zap`、`github.com/samber/slog-zap/v2`（现为 indirect；PR-M3 直接构建 logger）。
- 删除依赖：`spf13/pflag`、`spf13/viper`（envconfig 随 PR-M3 消失）。
- 本地开发：仓库根 `go.work`（忽略入库）`use . / protocol / sdks/go / _examples/chatroom` + `replace` 五个 igniti 模块指向 clone——仅开发便利，CI 与构建走 tag。

## 2. igniti 缺口补齐（igniti 仓库）

> 两 PR 均需同步更新 igniti 自己的 `docs/COVERAGE.md` §8（「未实现」行摘除）与 `docs/DESIGN.md`（registry 章节）；测试含 `-race`。

### 2.1 PR-I1：`contrib/registry` 扩展——endpoint 模型 + 客户端解析栈

现状：`registry.go` 只有 `Instance{ID,Name,Addr,Metadata}`（单地址）+ `Backend`/`Discovery`/`Watcher` + `Registrar`。messageloop 依赖的 endpoint/filter/picker/resolver 全缺（COVERAGE §8 末行「Consul / Redis / DNS 后端未实现」+「客户端 resolver/picker 未实现」）。

**模型扩展（igniti 侧设计变更，蓝本 = lynx v1.21.0 `contrib/registry`）**：

- `Endpoint{Protocol string, Addr string}`（lynx `registry.go:99`）；`Instance` 增加 `Endpoints []Endpoint`，**`Addr` 保留为主端点**（Registrar 契约不破坏：`Validate` 放宽为「Addr 与 Endpoints 至少其一非空」——现有 Registrar/内存后端零改动）。
- `Filter{Protocol string, IncludeUnhealthy bool}`（lynx `registry.go:117`）、`Status`/`StatusPassing`、`MatchFilter(f, inst)`、`EndpointOf(inst, protocol)`、`ProtocolGRPC` 等常量。
- 错误：`ErrBadName`、`ErrNotRegistered`、`ErrNoInstance`、`ErrResolverClosed`。
- **待评审小点 A**：`Endpoint.Addr` 与 `Instance.Addr` 的主端点关系是否写进 `EndpointOf` 的回退语义（`Endpoints` 无匹配 protocol 时是否回退 `Instance.Addr`）——建议：不回退，无匹配即 `ErrNoInstance`（显式优于隐式）；lynx 行为由实施 agent 比对源码并在 PR 报告。

**Resolver（蓝本 lynx `resolver.go` 481 行 + `watcher.go` 343 行）**：

- `NewResolver(d Discovery, opts...)`：`Get(ctx, name, filter)`、`GetAll(ctx, name, filter)`、`Subscribe`、`Close`；选项 `WithPicker/WithStaleMaxAge/WithPollInterval/WithResolverLogger`。
- `WithResolverClock(lynx.Clock)` → 换 igniti `contrib/clock`（`registry` 模块 go.mod 增加 clock 依赖）。
- watch 会话缓存 + stale max-age + 轮询兜底的语义按 lynx 原文 port；conformance 测试（lynx `conformance_test.go` 模式）搬入。
- messageloop 只用 `GetAll/Close`（`internal/proxy/service.go:352`、`main.go:218`），其余 API 面按蓝本保留（igniti 是公共库，不按消费者裁剪）。

**Picker（蓝本 lynx `picker.go` 81 行）**：`Picker.Pick(instances)`、`KeyedPicker.Pick(key, instances)`、`RandomPicker()/RoundRobinPicker()/RendezvousPicker()`（一致哈希——2026-10-15 由本团队上游到 lynx v1.19.0 的同源代码回归 igniti）。

### 2.2 PR-I2：新模块 `contrib/registry-redis`

蓝本 lynx `contrib/registry-redis/redis.go`（447 行）适配 igniti 契约：

- `New(client redis.UniversalClient, opts...) *Client`，实现 igniti `Backend`（Register/Heartbeat/Deregister，TTL key 续期）与 `Discovery`（List + Watch：pub/sub 变更通知 + 快照读，`Watcher.Next` 全量快照合并语义）。
- 选项 `WithKeyPrefix` / `WithTTL`；**「caller-built client 不负责关闭」契约保留**（messageloop 的三层显式 teardown 依赖它）。
- go.mod：`github.com/redis/go-redis/v9`（与 messageloop 同源依赖）。
- 测试：hermetic 单测（port lynx `redis_test.go` 355 行）+ 集成测试探测 `127.0.0.1:6379`、缺 Redis 静默 skip（对齐 messageloop 惯例）。

### 2.3 发布顺序

I1、I2 并行实施 → 各自验收 → 合入 igniti main → 按 §1.1 打 tag → 才允许 PR-M2 派发。

## 3. messageloop 迁移

### 3.1 PR-M1：`internal/log` shim + import 互换（D2）

- 新建 `internal/log/context.go`：**逐字节复刻** `x@v0.2.0/log/context.go`（70 行）——`WithContext/Context/FromContext`（ctx 私钥存 `*slog.Logger`，缺失回退 `slog.Default()`）、`DebugContext/InfoContext/WarnContext`、私有 `log()` 的三件语义全部保留：`runtime.Callers(3)` 的 PC 采集（调用点归位）、`Enabled` 门、`Handler().Handle` 直发；**`ErrorContext(ctx, msg, err, args...)` 的 err 位置参数怪癖保留**（err 序列化为 `"error", err.Error()`，nil 时 `"<nil>"` 字符串）——怪癖消除属构造期注入阶段（§6.1），不在本 PR。
- 36 个文件 import 互换 `github.com/lynxland/x/log` → `github.com/deeplooplabs/messageloop/internal/log`（纯机械，gofmt 分组归位）。
- `pkg/transport/ws/handler_test.go`：`x/encoding/json` → `encoding/json`。
- 门禁：根模块 `go build ./...` + `go test ./...`（Redis REQUIRED）+ `-race` 三包；**行为零变化**（shim 与 x/log 同码）。

### 3.2 PR-M2：registry 类型切换

- `internal/proxy/service.go`：`Picker/KeyedPicker` 接口、`RendezvousPicker()/RoundRobinPicker()/RandomPicker()`（`:109-114` 路由策略 switch）、`Filter{ProtocolGRPC}`、`Instance/Endpoint` → igniti 等价符号。
- `internal/registryhttp/registryhttp.go`：`Registry/Discovery/Watcher` 接口参数、`Instance/Endpoint/Status/MatchFilter/EndpointOf`、`ErrBadName/ErrNotRegistered/ErrNoInstance` → igniti。
- `internal/runtime/node.go:1134,1169`：`SetupProxy/createProxy` 的 `*registry.Resolver` 参数类型 → igniti Resolver。
- `cmd/server/main.go:423-471` `newRegistryResolver`：`registryredis.New(client, WithKeyPrefix)` → igniti registry-redis 同形构造；返回类型换 igniti（此 PR 允许最小限度动 main.go 的类型行以保编译，bootstrap 结构重写留给 M3）。
- 测试同步：`registry.NewMemory()`/`registry.Memory` → igniti 内存 Discovery（`internal/proxy/service_test.go`、`internal/runtime/node_test.go:605-606`、`internal/registryhttp/*_test.go`、`internal/proxy/service_redis_test.go`）。
- 门禁：§5 全量 + registry Redis 集成（目录 API 读写 + service-type proxy 经 Rendezvous 按键定向）。

### 3.3 PR-M3：bootstrap 重写（`cmd/server`）

**main 形状**（MIGRATION.md §2 范式）：

```go
func main() {
    if err := run(context.Background()); err != nil {
        fmt.Fprintln(os.Stderr, "error:", err)
        os.Exit(1)
    }
}

func run(ctx context.Context) error {
    fs := flag.NewFlagSet("messageloop", flag.ExitOnError)
    configPath := fs.String("config", "", "config file path")   // -c 短参保留
    logLevel := fs.String("log-level", "", "log level, default info")
    _ = fs.Parse(os.Args[1:])

    cfg, err := config.Load(config.Config{}, config.WithFile(*configPath)) // env tags 见下
    ... // cfg.Validate / warnPlaceholderCredentials / preflightFileDescriptors 原样

    logger, syncFn := newLogger(*logLevel) // slog-zap 构建；见下
    slog.SetDefault(logger)                // shim 的 fallback 锚点（应用层一次性设置）

    ... // node/cluster/broker/registry/proxy 构造序列原样（换 igniti registry 类型）

    return igniti.Run(ctx, units,
        igniti.WithLogger(logger),
        igniti.WithDrainFuncTimeout(config.ProcessShutdownBudget), // 30s：盖住四步的 1-3
        igniti.WithShutdownTimeout(10*time.Second),                // node.Shutdown 内部自界 10s（runtime.DefaultShutdownTimeout）
        igniti.WithDrain(drainFn),                                 // 见映射表
        igniti.WithClosers(registryRedisClient, registryDisc, registryResolver), // LIFO：resolver→disc→client
    )
}
```

**配置**：删 `envconfig.go`/`envconfig_test.go`；`internal/config` ~90 个字段加 `env:"MESSAGELOOP_<大写下划线路径>"` tag（`envConfigKeys` 表（`envconfig.go:24-125`）逐键映射；切片逗号分隔——igniti CONFIG.md 同语义）。**安全属性保真**：env 只能覆盖带 tag 的部署键，authorizer 规则/proxy backends 仍 config-file-only。`config_consistency_test.go` 改为反射校验「envConfigKeys 清单 ↔ config.go 的 env tag」一致性（清单常量保留在测试内或 config 包，作为单一可见性来源）。`--config-type`/`--config-dir` 删除（仓库与部署面零引用；`--log-level` 保留——`docs/developer/05:153`、`06:211` 运维面在用）。

**日志（D2 配套）**：`newLogger`：`zap.NewProduction()` → `slog.New(slogzap.New(zapL))`；`--log-level` 映射 zap level（lynx `lynx.go:483-491` 的 level 表同义）；`defer`/`WithClosers` 挂 `zapL.Sync()`。**`slog.SetDefault` 是应用装配点的显式一行**（igniti 自身绝不调用它，框架原则不受触碰；shim 的 fallback 锚在这里）。日志输出格式与今日 byte 级一致（同一 zap core）。

**Units**：

| 组件 | 现状（lynx.Service） | 迁移后（igniti.Unit） |
| --- | --- | --- |
| node | `OnPreStart(node.Run)` + PreStop 内 `node.Shutdown()` | `igniti.NewUnit(node.Run, func(ctx) error { node.Shutdown(); return nil })`（`node.Run` 非阻塞返回 nil，见 `node.go:354-432`；broker 启动失败 → unit 失败 → 全应用关停，与 lynx 反应等价） |
| ws/grpc×2/quic/kcp | `Name/Init(AppContext)/Start/Stop`，构造期已预绑 listener | `Run/Shutdown`；`Init` 删除（ws 的 `lx` 字段从未使用——盘点确认）；`var _ lynx.Service` 断言删；gRPC `Serve` 返回 `ErrServerStopped` 归一为 nil |
| admin HTTP | `lynxhttp.NewServer(handler, WithAddr)` | 装配点 `net.Listen("tcp", adminAddr)` + `ignitihttp.New(&http.Server{Handler: handler, ReadHeaderTimeout: ...}, ln)`（`contrib/builtin/http`，D5 更名后路径） |

**S1M-15 四步 drain 映射**（现状 `main.go:174-227` 注释与实现）：

| 四步 | 现状 | igniti 落点 |
| --- | --- | --- |
| 1. readiness 0 + 关全部 client listener（admin 留守） | PreStop 开头 `node.BeginDrain()` + `wsServer.Stop/grpcServers.Close/quic.Close/kcp.Close` | `drainFn`（`WithDrain`）：同一序列。admin 的 Shutdown 在阶段 3 才跑 →「draining 状态可观测」保持 |
| 2+3. Redirect{DRAIN,3516} + 等 drain_window+grace + DrainAll 兜底 | `node.DrainSessions(drainWindow)` | `drainFn` 内继续（同函数顺序执行） |
| 4. cluster teardown / proxy router close | PreStop 内 `node.Shutdown()` | node unit 的 `Shutdown`（阶段 3，drain 函数之后） |
| registry 三层 teardown | PreStop 尾部 resolver→disc→client | `WithClosers(client, disc, resolver)`——LIFO 关闭序 = resolver→disc→client（§2.2 契约配合） |

- 阶段 3 各 unit 的 Shutdown 对已在 drainFn 里关过的 listener 是幂等二跑（现状 `http.Server.Shutdown` 幂等已注释；gRPC/quic/kcp 的幂等性由实施 agent 逐一确认并写进 PR 报告——不幂等的补 once 守卫）。
- **异常路径语义变化（记录，不修）**：node unit Run 失败（如 broker 起不来）时 igniti 跳过 drain 函数，直接 Shutdown+closers——lynx 的失败路径同样不走 PreStop 的四步（启动失败无会话可排空），registry teardown 经 closers 仍然执行。等价。
- **预算**：`WithDrainFuncTimeout=ProcessShutdownBudget(30s)`（Validate 保证 drain_window+10s ≤ 30s，四步 1-3 放得下）；`WithShutdownTimeout=10s`（node.Shutdown 内部 `DefaultShutdownTimeout=10s` 自界，listener 幂等关是即时的）；`WithCloseTimeout` 默认 5s。端到端 worst case 从 30s 变 45s（三段预算相加），**现实路径不变**（Validate 不变量未动）；Validate 的 drain_window 规则注释同步改写一句（预算描述从单段改三段）。
- `igniti.WithHealth` 不用（node 自有 `/health` 处理器与 readiness 翻转，保持现状；igniti Health 留给未来）。

**buildinfo**：新建 `internal/buildinfo/buildinfo.go`（`Version/Commit/Date` 变量）；`Dockerfile:29-31` ldflags 路径 `github.com/lynxland/lynx/buildinfo.*` → `github.com/deeplooplabs/messageloop/internal/buildinfo.*`。不新增 /version 端点（parity：现状也未暴露）。

**`cmd/server/runtime.go`**：`Components() []lynx.Service` → `Units() []igniti.Unit`；`Close()` 语义保留（防御性释放）。

### 3.4 PR-M4：构建与文档

- `mise.toml`：`upgrade-lynx` → `upgrade-igniti`（`go get -u` 列 5 个实际消费模块；删 pubsub/kafka/schedule 三条本就未依赖的）；`:11,:13` 的「torchwood/lynx 版本对齐」注释按 igniti 事实改写。
- `AGENTS.md:70`（import 示例换 `internal/log`）、`CLAUDE.md:54,147,201`、`.github/copilot-instructions.md:50`。
- `docs/developer/`：`05-observability.md:10,152-154`（x/log + zap provider + `--log-level` 描述改 internal/log + slog-zap 直构）、`01-architecture.md:303`、`02-configuration.md:9,67,455`（env 机制改 tag 表述）、`03-server-api.md:184,236`（ Registrar 指引改 igniti 等价物）、`06-development.md:27,255`。历史设计文档（如 2026-10-15 的 lynx 上游记录）不改——历史事实。
- 四模块 `go build ./...` 终验 + `go.mod` 图检查（`go mod tidy` 后 lynxland 零残留）。

## 4. PR 计划与依赖

| PR | 仓库 | 文件面 | 依赖 | 可并行 |
| --- | --- | --- | --- | --- |
| I1 registry 扩展 | igniti | `contrib/registry/*` + COVERAGE/DESIGN 文档 | — | 与 I2、M1 并行 |
| I2 registry-redis | igniti | `contrib/registry-redis/*`（新） | I1 的模型扩展（合入序 I1→I2，编写可并行） | 与 M1 并行 |
| I3 basics→builtin 更名 | igniti | `git mv contrib/basics contrib/builtin` + module path + go.work + 引用方（`contrib/web` 等，grep 全树）+ 全部 docs 提及 | I1+I2 验收（共享 go.work/文档面，串行） | — |
| tag 发布 | igniti | refs | I1+I2+I3 验收 | — |
| M1 log shim | messageloop | `internal/log/*`（新）+ 36 文件 import + ws 测试 | — | 与 igniti 侧并行 |
| M2 registry 切换 | messageloop | `internal/{proxy,registryhttp,runtime/node.go}` + 测试 + main.go 类型行 | tag | M1 后（无文件冲突也可同刻，串行稳妥——node.go 重叠面小） |
| M3 bootstrap | messageloop | `cmd/server/*`、`internal/config` env tags、`internal/buildinfo`（新）、Dockerfile、go.mod | M2 | — |
| M4 构建文档 | messageloop | mise/AGENTS/CLAUPE/copilot/docs | M3 | — |

每个 messageloop PR 落 main 一个 commit（现行直推 main 纪律）；igniti PR 同理。子代理不 commit，主代理验收后统一落。

## 5. 测试与验收（全 PR 门禁）

- **每 PR**：受影响模块 `go build ./... && go test ./...`；gofmt + lint 0；涉及并发面加 `-race`。
- **S1M 验收口径继承**：`-race` 三包（`internal/runtime`、`pkg/redisbroker`、`internal/channel`）+ `MESSAGELOOP_TEST_REDIS_REQUIRED=1` 全量 + `go test ./sdks/go/...` + `cd sdks/ts && npm test`（M0 已验证基线绿：根模块全量 241s/76s 通过、-race 三包通过、双 SDK 通过）。
- **M2 专项**：registry Redis 集成——registryhttp 目录 API 读写往返、service-type proxy 经 Rendezvous 按键定向（2026-10-15 设计 §3 的行为回归）。
- **M3 专项（手动 smoke，脚本化进 PR 报告）**：`config.yaml` 启动 → `/health` 200 → SIGTERM → 日志按序出现：readiness 翻转、listener 关闭、3516 Redirect 排空窗口、DrainAll 兜底、cluster teardown；drain 期间 `/health` 仍 503 可读（admin 留守）；`--log-level debug` 生效；`MESSAGELOOP_BROKER_REDIS_ADDR` env 覆盖生效。
- **igniti I1/I2**：各模块 `go test ./... -race`；I2 集成探测 6379（缺则 skip）。

## 6. 风险、回滚与技术债

### 6.1 shim 技术债（D2 的代价，记录在案）

`internal/log` 复刻了 igniti 刻意不提供的 logger-in-ctx（COVERAGE:95「不提供 logger-in-ctx」）。**后续路线（独立设计，不在本迁移）**：组件构造期注入 `*slog.Logger`（沿用仓库 `Set*` 注入习惯，~15 个构造点）+ 4 处 `client_id` 改 `ignitilog.WithAttrs` + 基础 handler 换 `NewAttrsHandler(StdlibJSON)`（届时日志字段名从 zap 风格变 slog 标准风格，需观测面同步）。在此之前：`ErrorContext` 的 err-as-string 怪癖、`"<nil>"` 噪声、ctx 藏 logger 全部保留。

### 6.1b config 指针 env 的包装层（M3 偏差 1；已于 2026-12-28 收敛）

> **已收敛（2026-12-28）**：igniti `contrib/config v0.2.0` 已交付指针标量（`*int`/`*bool` 设置即新分配指针）与非 nil 指针块覆盖（nil 块不激活），与本应用 M3 walker 语义一致。messageloop 已按原「后续路线」删除 `load.go` 的 `applyEnv`/`parseEnvTag`/`setEnvField` 本地 walker，`Load` 直接调 `igcfg.Load`（不再传 `WithoutEnv()`）并仅保留 `applyTLSEnv` 显式 10 键表：`TLSConfig` 五个字段路径的两叶子标 `env:"-"`（因 igniti `parseEnvTag` 只取逗号前第一个名字，多别名 tag 直传 `igcfg` 会把 `SERVER_API_TLS_*` 串写进全部五个 TLS 块）。同时 `config v0.2.0` 新增的 YAML `${VAR}` / `${VAR:-默认值}` 占位符随之启用（原 `WithoutEnv()` 在新版会一并关闭占位符并对含 `${` 的文件报错，故必须去掉）；优先级仍为 `defaults < 文件（展开后）< env tag/TLS 键`。键数对账不变：88 = 76 非 TLS tag 字段 + 10 TLS 键表键 + 2 proxy `os.Getenv` 键，一致性测试钉死 tag / `env:"-"` / 清单三方对齐并补 TLS 双向隔离与占位符用例。

历史背景（M3 当时状态，保留备查）：igniti `contrib/config v0.1.0` 的 `applyEnv` 不支持指针字段（`*int`/`*bool` 叶子报 unsupported kind、指针结构块静默不生效）——而 messageloop 的 `server.broadcast.enabled`、`server.presence_batching` 三键、准入两指针键全是指针形态，故 M3 以本地 tag 驱动 walker 承载 env 半。

### 6.2 其余风险

| 风险 | 缓解 |
| --- | --- |
| igniti Instance 模型扩展是其公共 API 变更 | PR-I1 同步其 DESIGN/COVERAGE 文档；`Addr` 主端点语义保持，现有 Registrar/内存后端零改动 + 全量测试 |
| 端到端关停预算 30s→45s（worst case） | 现实路径不变（Validate 不变量保留）；部署侧 grace ≥45s 的建议写进 02-configuration 文档更新 |
| `EndpointOf` 无匹配的回退语义分歧 | §2.1 待评审小点 A——批准时定夺 |
| registry 行为漂移（lynx→igniti port） | conformance 测试搬移 + M2 集成专项 + 既有 proxy/registryhttp 测试全量复跑 |
| tag 误发 | tag 只增不改（§1.1）；go.mod 固定版本天然可回退到 lynxland（revert 单个 commit 即回 M0 前） |

## 7. 非目标

- **不做** logger 构造期注入 / ignitilog 切换（§6.1 后续独立设计；D2 拍板 shim 先行）。
- **不做** eventbus/messaging/cluster-contrib/schedule 迁移（messageloop 未用；集群自建）。
- **不做** igniti `WithHealth`/`WithEvents`/`contrib/web` 中间件接入（现状 admin 形态保持；未来项）。
- **不动** `protocol/`、`sdks/`、`_examples/` 的依赖（零 lynxland 依赖，盘点确认）。
- **不做** config 动态更新（`config.Store[T]`）——现状静态配置语义保持。
- **不改** 历史设计文档中的 lynx 记录（历史事实）。
