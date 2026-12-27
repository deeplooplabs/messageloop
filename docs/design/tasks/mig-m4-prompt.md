# MIG-M4 第三方实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

规格：docs/design/2026-12-27-lynx-to-igniti-migration.md §3.4 + §5 终验。**前置：M1/M2/M3 均已落地。**

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录（工作目录）：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **MIG-M4：构建与文档收尾 + 全仓终验**。规格书：docs/design/2026-12-27-lynx-to-igniti-migration.md §3.4。

前三 PR 已落：M1（internal/log shim 取代 x/log）、M2（registry 切到 igniti，registryhttp 响应删 version/tags、增 status/endpoints[]{protocol,addr}）、M3（bootstrap 重写为 igniti.Run；flag 只剩 --config/-c 与 --log-level；env 改 igniti config tag；三段关停预算 30/10/5s；buildinfo 自建）。

## 交付物

### 1. mise.toml
- `upgrade-lynx` 任务（~:22-32）→ `upgrade-igniti`：`go get -u` 只列实际消费的五个模块（igniti、contrib/builtin、contrib/config、contrib/registry、contrib/registry-redis）；删 pubsub/kafka/schedule 三条本就未依赖的。
- `:11,:13` 的「torchwood / lynx 版本对齐」注释按事实改写（buf/golangci-lint 钉版本的参照说明）。

### 2. AI/agent 指引文件
- `AGENTS.md:70` import 示例：`"github.com/lynxland/x/log"` → `"github.com/deeplooplabs/messageloop/internal/log"`；Key Files 一节若无 lynx 残留则不动其他。
- `CLAUDE.md:54,147,201`：`mise run upgrade-lynx`→`upgrade-igniti`；「Integrates with lynx framework」「cmd/server entry point using lynx framework」→ igniti 表述（plain main + igniti.Run）。
- `.github/copilot-instructions.md:50`：「Use lynx framework options pattern and config package structs」→ igniti 表述（强类型 config.Load + env tag、Unit/WithDrain 模式）。

### 3. docs/developer（行号为基线锚点，grep 重锚；逐处核对上下文后改写，不机械替换）
- `01-architecture.md:303`：架构表述里的 lynx → igniti（Unit/装配点表述）。
- `02-configuration.md:9,67,455`：配置机制表述——viper/BindEnv 表 → igniti `config.Load` 逐字段 `env:"MESSAGELOOP_..."` tag（可见性=带 tag 的键，authorizer/proxy backends/cells 仍 config-file only）；补三段关停预算（drain 函数 30s/Shutdown 10s/Close 5s，worst case 45s——部署侧 termination grace 建议 ≥45s）与「未知配置键报错」「无 --config 不再隐式搜当前目录」两个行为差异。
- `03-server-api.md:184,236`：外部 registrant 的 Registrar 指引从 lynx 换 igniti（`registry.NewRegistrar`+`WithDrain` 表述）；**同步 registryhttp 响应字段变化**（instances[] 删 version/tags、增 status 与 endpoints[]{protocol,addr}；请求体不变——version/tags 仍接受但被丢弃，注明）。
- `05-observability.md:10,152-154`：`github.com/lynxland/x/log` → `internal/log` shim（构造期注入是记录在案技术债，链接设计文档 §6.1）；zap 后端表述改为「slog-zap 直接构建 + slog.SetDefault 于装配点」；`--log-level` 语义不变；client_id ctx 机制照旧（shim 同码）。
- `06-development.md:27,255`：upgrade-lynx → upgrade-igniti；开发依赖表述（igniti 本地 clone + go.work 联调、tag 发布消费）。
- 历史设计文档（2026-10-15 等）的 lynx 记录**不改**（历史事实）。

### 4. 全仓终验（§5 口径，全部原文贴报告）
- 四模块：`go build ./...` ×4（根、protocol、sdks/go、_examples/chatroom）+ 根模块 `MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./... -count=1`。
- `-race` 三包：`go test -race ./internal/runtime/... ./pkg/redisbroker/... ./internal/channel/... -count=1`（同机 loadgen 负载下 TakeoverRace/CommandBus 偶发 flake 为已知既有问题——失败先单测复跑并注明）。
- `go test ./sdks/go/... -count=1`；`cd sdks/ts && npx jest --maxWorkers=2`（**注意：jest 有既有句柄泄漏不退出——结果打印出来后进程挂着属已知，等它打印完汇总行即可读输出，勿等退出**）。
- **零残留断言**（全部贴输出）：`grep -rn lynxland go.mod */go.mod`（四模块）为空；`grep -rln lynxland --include="*.go" .` 为空；`grep -rn lynxland Dockerfile mise.toml AGENTS.md CLAUDE.md .github/copilot-instructions.md` 为空；`grep -rn "lynx" docs/developer/*.md` 仅允许历史陈述性残留（逐条列出并判断）。
- `gofmt -l` 空 + `golangci-lint run` 0 issues。
- `git grep -n "upgrade-lynx"` 为空。

## 硬性约束

- 只改：mise.toml、AGENTS.md、CLAUDE.md、.github/copilot-instructions.md、docs/developer/*.md。**零代码改动**（发现代码问题报告，不顺手修）。
- 在途未提交文件不还原、不修改、不提交；不 git commit/push。
- 文档改写遵循各文档既有语言与结构（中文为主），改动最小化——只动涉及 lynx/env/registry 字段/关停预算的段落。

## 完成报告（必须交回，中文）

1. 改动文件清单（每文件的改动点摘要）
2. 终验命令与输出尾行全集（原文）
3. 零残留断言输出（含 docs/developer 允许残留的逐条判断）
4. 偏差及理由
````

---

主 agent 验收提示（不随 PR 派发）：

- 零残留三件套（go.mod/.go/构建面）机器复核；docs 残留人工过目。
- 四模块 + -race 三包 + 双 SDK 绿。
- 02/03/05 的行为差异段落（预算三段、未知键报错、registryhttp 字段）与技术事实一致（对照 M2/M3 报告）。
- mise 任务可跑（`mise run upgrade-igniti` 干跑校验）。
