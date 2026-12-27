# MIG-M1 第三方实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

规格：docs/design/2026-12-27-lynx-to-igniti-migration.md §3.1（已获用户批准；D2 拍板：shim 先行，**行为零变化**）。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录（工作目录）：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **MIG-M1：`internal/log` shim（逐字节复刻 `github.com/lynxland/x/log`）+ 全仓 import 互换**。规格书（必须先通读再改代码）：

docs/design/2026-12-27-lynx-to-igniti-migration.md §3.1

## 交付物

1. **新文件 `internal/log/context.go`**：内容 = 下面源码**逐字节复刻**（包名保持 `log`；唯一允许的增量是 package 子句上方加一段简短 doc 注释，说明：这是 lynx→igniti 迁移期的应用仓库桥接 shim（D2 拍板），API 与 `github.com/lynxland/x/log@v0.2.0` 完全一致，技术债与后续构造期注入路线见 docs/design/2026-12-27-lynx-to-igniti-migration.md §6.1）：

```go
package log

import (
	"context"
	"log/slog"
	"runtime"
	"time"
)

var logKey struct{}

func WithContext(ctx context.Context, kwargs ...interface{}) context.Context {
	logger := FromContext(ctx)
	return Context(ctx, logger, kwargs...)
}

func Context(ctx context.Context, logger *slog.Logger, kwargs ...interface{}) context.Context {
	logger = logger.With(kwargs...)
	return context.WithValue(ctx, logKey, logger)
}

func FromContext(ctx context.Context, kwargs ...interface{}) *slog.Logger {
	logger, ok := ctx.Value(logKey).(*slog.Logger)
	if !ok {
		logger = slog.Default()
	}
	if len(kwargs) == 0 {
		return logger
	}
	return logger.With(kwargs...)
}

func DebugContext(ctx context.Context, msg string, args ...any) {
	log(ctx, slog.LevelDebug, msg, args...)
}

func log(ctx context.Context, level slog.Level, msg string, args ...any) {
	logger := FromContext(ctx)
	if !logger.Enabled(ctx, level) {
		return
	}
	var pc uintptr
	var pcs [1]uintptr
	// skip [runtime.Callers, this function, this function's caller]
	runtime.Callers(3, pcs[:])
	pc = pcs[0]
	r := slog.NewRecord(time.Now(), level, msg, pc)
	r.Add(args...)
	if ctx == nil {
		ctx = context.Background()
	}
	_ = logger.Handler().Handle(ctx, r)
}

func InfoContext(ctx context.Context, msg string, args ...any) {
	log(ctx, slog.LevelInfo, msg, args...)
}

func WarnContext(ctx context.Context, msg string, args ...any) {
	log(ctx, slog.LevelWarn, msg, args...)
}

func ErrorContext(ctx context.Context, msg string, err error, args ...any) {
	errmsg := "<nil>"
	if err != nil {
		errmsg = err.Error()
	}
	args = append(args, "error", errmsg)
	log(ctx, slog.LevelError, msg, args...)
}
```

   **三件语义一个都不能改**：`runtime.Callers(3, ...)` 的 PC 采集深度（调用点归位）、`Enabled` 门 + `Handler().Handle` 直发（不经 Logger 裸方法）、`ErrorContext` 的 err 位置参数 → `"error", err.Error()`（nil 时字符串 `"<nil>"`）。
   另加一个表驱动测试文件 `internal/log/context_test.go`：ctx 无 logger 回退 slog.Default()、Context 注入后 FromContext 取回、kwargs 叠加、ErrorContext 的 nil err 产出 `"error","<nil>"`、PC 采集的 caller 归位（slog test handler 断言 record.PC 属于本测试文件）。

2. **import 互换**：把根模块所有 `github.com/lynxland/x/log` 的 import 换成 `github.com/deeplooplabs/messageloop/internal/log`（调用点零改动——两包 API 完全一致）。**权威清单以实施时 grep 为准**：

   grep -rl 'github.com/lynxland/x/log' --include='*.go' .

   预期 ~36-40 个文件（基线盘点 36；S1M-19/20 落地后可能有少量新增），分布：`cmd/server/`、`internal/{runtime,session,proxy,registryhttp,serverapi,config,stream}/`、`pkg/{redisbroker,transport/*}/`（含 7 个 _test.go）。import 分组照 AGENTS.md 三段式归位（本地 import 组）。

3. **`pkg/transport/ws/handler_test.go`**：`github.com/lynxland/x/encoding/json` → `encoding/json`（标准库组归位；调用点零改动——就一处 `json.Marshal`）。

4. **go.mod**：`go mod tidy`——确认 `github.com/lynxland/x` 从 require 消失；**`github.com/lynxland/lynx*` 四条保留**（M2/M3 才动）。

## 硬性约束

- **行为零变化**：除 import 行与新文件外不动任何代码；不「顺手修」ErrorContext 怪癖、不做构造期注入、不引入 igniti 依赖（那是记录在案的技术债，§6.1 另行设计）。
- `cmd/loadgen/` 与其他在途未提交文件**不碰**（另一会话的 S1M-21 工作；已确认其中无 x/log import，无需处理）。
- sdks/go、sdks/ts、protocol、_examples 模块零改动（无 lynxland 依赖）。
- 不要 `git commit` / `git push`；改动留在工作树。
- gofmt 你改动的文件；`golangci-lint run` 0 issues。
- 测试命令（Redis 已在 127.0.0.1:6379）：

  go build ./... && MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./... -count=1

  go test -race ./internal/runtime/... ./pkg/redisbroker/... ./internal/channel/... -count=1

  （-race 三包约需 5-6 分钟，耐心等。）

## 完成报告（必须交回，中文）

1. 改动文件清单（新文件 + 换 import 的文件数；与 grep 清单核对无遗漏——grep 结果粘贴）
2. go.mod diff 尾行（x 依赖消失、lynx 四条保留）
3. 测试命令与输出尾行（原文粘贴，含 -race 三包）
4. 任何偏差及理由（尤其：doc 注释的最终措辞；是否有基线 36 之外的新增文件——逐个列出）
````

---

主 agent 验收提示（不随 PR 派发）：

- shim 与 x/log 逐字节 diff（除 doc 注释外零差异）；Callers(3)/Enabled/Handle 直发/ErrorContext 怪癖三件钉死。
- 换完后 `grep -rl lynxland/x/log` 为空（根模块）；`go.mod` 无 `lynxland/x`、lynx 四条仍在。
- 全量 + -race 三包绿；ws handler_test 的 json 换标准库。
- cmd/loadgen 零触碰（diff 检查）。
