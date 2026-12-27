# MIG-M3 第三方实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

规格：docs/design/2026-12-27-lynx-to-igniti-migration.md §3.3。**前置：M1（internal/log shim）与 M2（registry 切换）均已落地。**

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录（工作目录）：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **MIG-M3：cmd/server bootstrap 重写——lynx Runner/App 生命周期换成 plain main + igniti.Run**。规格书（必须先通读再改代码，尤其 §3.3 的 Units 表、四步 drain 映射表与预算映射）：

docs/design/2026-12-27-lynx-to-igniti-migration.md §3.3

igniti 参考源码（只读，本机可 go get）：
- /home/qiulin/workspace/deeplooplabs/igniti/run.go、options.go、unit.go（Run 语义：摘流→drain 函数→并发 Shutdown→LIFO closers；选项 WithLogger/WithDrain/WithDrainFuncTimeout/WithShutdownTimeout/WithCloseTimeout/WithClosers）
- /home/qiulin/workspace/deeplooplabs/igniti/contrib/builtin/http/http.go（ignitihttp.New(srv, ln)）
- /home/qiulin/workspace/deeplooplabs/igniti/contrib/config/config.go（Load[T](defaults, WithFile(path))——defaults<文件<env；空路径=纯 defaults+env；非空路径未知键报错）

## 交付物

### 1. main.go 重写（核心）

```go
func main() {
    if err := run(context.Background()); err != nil {
        fmt.Fprintln(os.Stderr, "error:", err)
        os.Exit(1)
    }
}

func run(ctx context.Context) error {
    fs := flag.NewFlagSet("messageloop", flag.ContinueOnError)
    configPath := fs.String("config", "", "config file path")
    fs.StringVar(configPath, "c", "", "config file path (shorthand)")
    logLevel := fs.String("log-level", "", "log level, default info")
    if err := fs.Parse(os.Args[1:]); err != nil { return err }

    cfg, err := config.Load(config.Config{}, config.WithFile(*configPath))
    if err != nil { return err }
    // cfg.Validate / warnPlaceholderCredentials / preflightFileDescriptors 原样搬入
    // node/cluster/broker/metrics/registry/proxy 构造序列原样（registry 类型已是 igniti——M2 已落）
    // S1M-19 cell routing 装配（grep SetCellRouting / warnCellRoutingConfig 在现 main.go 的接线，原样保留）

    logger := newLogger(*logLevel)        // 见下
    slog.SetDefault(logger)               // shim 的 fallback 锚点（应用装配点显式一行）
    defer syncLogger()

    // …构造 node、transports（构造期绑 listener）、admin（net.Listen + ignitihttp.New）…

    units := []igniti.Unit{ nodeUnit, adminUnit, /* ws、grpc×2、quic?、kcp? */ }

    return igniti.Run(ctx, units,
        igniti.WithLogger(logger),
        igniti.WithDrainFuncTimeout(config.ProcessShutdownBudget), // 30s：盖住四步的 1-3
        igniti.WithShutdownTimeout(10*time.Second),               // node.Shutdown 内部自界 10s
        igniti.WithDrain(drainFn),                                 // 四步映射表的前三步
        igniti.WithClosers(registryRedisClient, registryDisc, registryResolver), // LIFO=resolver→disc→client
    )
}
```

**Units 转换表**（每个都要落地并报告 idempotency 核查结论）：

| 组件 | Run(ctx) | Shutdown(ctx) |
| --- | --- | --- |
| node | `node.Run(ctx)`（非阻塞返回 nil——现 OnPreStart 语义；broker Ready 等待与失败上抛保持） | `node.Shutdown()` 包成 error |
| ws.Server | 现 Start（阻塞 serve；ctx 取消退出） | 现 Stop（关 listener + http.Server.Shutdown——须幂等） |
| grpc ×2（client/admin API） | Serve 循环；**返回 grpc.ErrServerStopped 归一为 nil** | 现 Stop/Close（GracefulStop→预算强断；幂等核查） |
| quic.Server / kcp.Server | 现 Start | 现 Close（幂等核查，不幂等补 once 守卫） |
| admin HTTP | `ignitihttp.New(&http.Server{Handler: handler, ReadHeaderTimeout: 5*time.Second}, ln)`——装配点 `net.Listen("tcp", adminAddr)` 提前绑（错误同步报）；bearer auth/mux/registry 路由 handler 原样 | ignitihttp 自带（Serve→GracefulStop） |

**四步 drain 映射（S1M-15，main.go 现注释 :174-227 原文保留到 drainFn）**：drainFn 顺序执行：①`node.BeginDrain()` + `wsServer.Stop(ctx)` + `grpcServers.Close()` + `quicServer.Close()` + `kcpServer.Close()`（admin 留守——其 Shutdown 在阶段 3 才跑）②③`node.DrainSessions(drainWindow)`；④ node.Shutdown 走 node unit 的 Shutdown（阶段 3，drain 函数之后）；registry 三层 teardown 走 WithClosers（阶段 4 LIFO）。**端到端预算注释改写**：从单段 30s 改为三段 30/10/5s（worst case 45s，现实路径不变——Validate 的 drain_window+10s≤30s 不变量不动，`internal/config` 里该规则注释同步一句）。

**删除**：`lynx.NewRunner`/`lynx.App`/`app.OnPreStart`/`app.OnPreStop`/`app.Register`/`lynx.WithName`/`lynxhttp.NewServer`/`zap.NewLogger` provider 全部接线。

### 2. logger（D2 配套——保持 zap 输出格式）

- `newLogger(level string)`：`zap.NewProduction()`（level 字符串映射：debug/info/warn/error，空=info；非法值报错）→ `slog.New(slogzap.New(zapL))`；`syncLogger()` = `zapL.Sync()`（run() 里 defer）。
- 依赖转直接：`go.uber.org/zap`、`github.com/samber/slog-zap/v2`（已在 go.sum）。

### 3. env 配置迁移（删 envconfig.go/envconfig_test.go）

- `internal/config` 全部 env 可见字段加 `env:"MESSAGELOOP_<大写下划线路径>"` tag——**单一来源 = 现 envconfig.go 的 envConfigKeys 表（含 S1M-19 加的 cluster.cell_id，grep 重锚逐键映射）**；authorizer/proxy backends/cells 结构体保持无 tag（config-file only——安全属性保真）。
- `cmd/server/config_consistency_test.go` 重写：反射枚举 config.go 的全部 env tag ↔ 键清单常量双向对齐（清单挪进 internal/config 或测试内，作为可见性单一来源）；补：每个 tag 名 = MESSAGELOOP_ + 路径大写下划线的机械规则断言。
- **行为差异记录**：igniti config 非空路径下未知键报错（viper 忽略）——过一遍 `config.yaml`/`config-example.yaml`/`configs/*` 确认零未知键；无 --config 时不再隐式搜 "."（裸 defaults+env 启动，显式优于隐式——报告注明）。

### 4. transport servers 去 lynx.Service

- 4 个 `pkg/transport/{ws,grpc,quic,kcp}/server.go`：`Name()/Init(lynx.AppContext)/Start/Stop` → `igniti.Unit`（Run/Shutdown）；`var _ lynx.Service` 断言删；ws 的未用 `lx` 字段删；构造期已绑 listener 的现状保持。
- `cmd/server/runtime.go`：`Components() []lynx.Service` → `Units() []igniti.Unit`；`Close()` 防御性释放语义保留。

### 5. buildinfo + Dockerfile

- 新 `internal/buildinfo/buildinfo.go`（`var Version, Commit, Date string` + doc 注释）；`Dockerfile:29-31` ldflags 路径 `github.com/lynxland/lynx/buildinfo.*` → `github.com/deeplooplabs/messageloop/internal/buildinfo.*`。
- 不新增 /version 端点（parity）。

### 6. go.mod

- `go get github.com/deeplooplabs/igniti@v0.2.0 github.com/deeplooplabs/igniti/contrib/builtin@v0.1.0 github.com/deeplooplabs/igniti/contrib/config@v0.1.0`
- tidy 后 `github.com/lynxland/lynx`、`lynx/contrib/zap` 消失；`spf13/pflag`、`spf13/viper` 随 envconfig 删除而消失；zap/slog-zap 转直接。
- **验收线：`grep lynxland go.mod` 为空**（M2 已移除 registry 两条）。

## 硬性约束

- 只改：`cmd/server/*`（main/runtime/envconfig 删除/一致性测试）、`internal/config/*`（env tag + Validate 注释一句）、`internal/buildinfo/*`（新）、`pkg/transport/{ws,grpc,quic,kcp}/server.go`（Unit 化）、`Dockerfile`、`go.mod/go.sum`。node/proxy/registryhttp/session 内部**不动**。
- 在途未提交文件（cmd/loadgen 等）不还原、不修改、不提交；不 git commit/push；gofmt + lint 0 issues。
- 现有行为保真清单（报告逐项确认）：fd preflight 与日志行、placeholder 告警、S1M-19 cell 装配、S1M-15 四步顺序与日志、admin 的 bearer auth 与 /health 豁免、drain 期间 admin 可观测、--log-level 生效、MESSAGELOOP_* env 覆盖生效。
- 测试（Redis 在 127.0.0.1:6379；同机 loadgen 负载下 TakeoverRace/CommandBus 偶发 flake 为已知既有问题——失败先单测复跑）：

  go build ./... && MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./... -count=1

  go test -race ./internal/runtime/... ./pkg/redisbroker/... ./internal/channel/... -count=1

- **手动 smoke（必须做，输出贴报告）**：`go run ./cmd/server --config ./config.yaml` 起服 → `curl /health` 200 → `SIGTERM` → 日志按序：readiness 翻转→listener 关闭→3516 Redirect 排空→DrainAll 兜底→cluster teardown；drain 中途 `curl /health` 得 503（admin 留守）；`--log-level debug` 生效；`MESSAGELOOP_BROKER_TYPE=memory` 覆盖生效。

## 完成报告（必须交回，中文）

1. 改动文件清单 + go.mod require 前后对照
2. Units/drain 映射落地核对表（每行：规格要求→实现位置→idempotency 结论）
3. smoke 的完整日志摘录（四步顺序证明）
4. 测试输出尾行（原文，含 -race 三包）
5. 偏差及理由（尤其：env tag 迁移的键数对账、未知键检查结果、flag 行为差异、grpc ErrServerStopped 归一点、预算注释改写）
````

---

主 agent 验收提示（不随 PR 派发）：

- `grep -rn lynxland go.mod` 空、`grep -rln lynxland/lynx --include=*.go` 空（根模块全净）。
- 四步顺序 smoke 日志逐条核对；drain 期间 /health 503；admin 留守。
- env tag 数 = envConfigKeys 清单数（一致性测试双向对齐）；authorizer/proxy/cells 无 tag。
- Dockerfile ldflags 指向 internal/buildinfo；镜像构建口径（docker build 可选，至少 go build -ldflags 注入验证）。
- 全量 + -race 三包绿；cmd/loadgen 零触碰。
