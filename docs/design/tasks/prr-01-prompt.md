# PRR-01 实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

依赖：无。本 PR 单独落地——它重新生成全部 proto 产物，落地之前不派发任何其他 PRR。基线：`main@9cfd7ce`。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录（工作目录）：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **PRR-01（proto 注释与码表卫生）**。唯一规格书（必须先通读再动手）：

docs/design/tasks/prr-01-proto-hygiene.md

背景设计（只读，按编号查，不必通读）：docs/design/2026-12-26-protocol-release-review.md 的 P2-4、P2-5、P2-7、P2-12、P1-24、D14、DOC-10 与 §11。

这个 PR 不改任何线格式、字段号、类型或行为。它的产出是：五个 proto 的注释全部变成准确的英文、错误码表与断连码表注释与实现一致、四条失效的 lint 指令删除、五个 swagger 的标题有意义，然后重新生成全部产物。规格与本提示冲突时以规格为准；两者都没写到的情况，按“注释必须与代码一致”判断，并在完成报告里说明。

## 动手前先读

- 五个 proto 全文：`proto/messageloop/client/v2/service.proto`、`proxy/v2/proxy.proto`、`server/v2/api.proto`、`shared/v2/errors.proto`、`shared/v2/types.proto`。共 74 行中文注释（含行尾注释），内部代号与过期进度说明的清单见规格 §2.1。
- `error_codes_test.go` 全文：`productionErrorCodes`（:20-47）与 `TestWellKnownErrorCodeTable`（:55-77）。注意它不扫描源码，并且把注释区里所有四个字母以上的全大写记号都当作错误码。
- `internal/wire/disconnect.go`（:49-57、:73-98、:130-137 的注释）、`pkg/transport/framing/framing.go:174-175`。
- 翻译注释时用来对照实现的发出点：错误码 `internal/session/namespace.go:41`、`:54`，`internal/session/client.go:1479`、`:1923`、`:1927`、`:2180`；断连码 3502 的三个触发点 `internal/runtime/cluster_commands.go:390`、`internal/runtime/cluster_repair.go:546`、`internal/runtime/cluster_resume.go:169`。其余字段按需 grep 实现（`PublishAck{` 的构造处、`Message.id` 的拼装处、`Redirect` 的三个发送点、`Connected.subscriptions` 的回填处等）。
- `buf.yaml`、`buf.gen.yaml`、`.github/workflows/ci.yml:78-83`（CI 的校验是：重新生成后 `git diff --exit-code`）。
- `sdks/go/README.md:110`、`sdks/go/MIGRATION_GUIDE.md:94`、`docs/protocol.md:551-575`。

## 硬性约束

- 只改规格 §2 列出的文件，以及 `buf generate` 的产物。不改任何字段、枚举值、字段号、service、rpc、option 的值；不增删 import；不动 `buf.gen.yaml`；不引入新依赖（不新增 buf dep，不加 openapiv2 的文件选项）。四条 lint 指令的删除与 `buf.yaml` 的 `breaking.use` 改动是规格明确要求的，仅此两处例外。
- Go 与 TS SDK 的源码不动（只改 `sdks/go` 的两行文档）。`docs/protocol.md` 只改 `:562`、`:564` 两行。
- 翻译要求：英文，简洁，陈述事实。字段注释说明它是什么、何时出现、取值含义；不逐字机翻；不新增任何行为承诺；不保留中文专有说法的直译。JSON 编码、offset 缺省语义、`resumed`、ephemeral 这些处的原意必须保留。规格 §2.1 列出的“已知需要保留原意”的两处照办。
- `errors.proto` 的 `Error.code` 注释里，除 21 个错误码之外不能出现任何四个字母以上的全大写词（规格 §2.2）。
- 生成纪律（规格 §3）：整个任务最多 2 次 `buf generate`。proto 全部改完、`buf lint` 为 0、自查通过之后才跑第一次；之后若又改了 proto，才跑第二次。完整生成：不带 `--path`、不带 `--clean`，不改用本地插件。遇到 429 按 `Retry-After` 等待后再跑，这计入 2 次的额度，所以第一次之前务必自查充分。
- 不要 `git commit` / `git push`；改动留在工作树。工作树里 `docs/design/` 下有别人的在途改动（两份文档与本任务的规格、提示），照「不还原、不修改、不提交」处理。临时文件只放 `/tmp`。
- gofmt 你改动的 Go 文件。
- 测试与校验命令（本 PR 不需要 Redis）：

  buf lint

  go build ./... && go vet ./...
  go test . -run TestWellKnownErrorCodeTable -count=1 -v
  go test ./internal/wire/... ./pkg/transport/framing/... -count=1
  (cd protocol && go build ./... && go vet ./...)
  (cd protocol/proxyserver && go build ./...)
  (cd sdks/go && go build ./... && go vet ./...)
  (cd _examples/chatroom && go build ./...)
  (cd sdks/ts && npx tsc --noEmit)
  golangci-lint run

  不要用 `-run TestErrorCodes`：它匹配不到任何测试，会静默通过。不需要跑全量 `go test ./...`、jest 或任何需要 Redis 的测试，验收由主 agent 负责。

## 完成报告（必须交回，中文）

1. 改动文件清单（含重新生成的产物清单，注明 `git diff --stat` 的尾行）。
2. `buf generate` 实际执行次数、每次的原因、是否遇到过 429。
3. 上面每条校验命令的输出尾行（原文粘贴）。
4. 翻译过程中发现的“注释与代码不符”逐条列出：原注释、改后的英文、依据的 `file:line`。
5. 与规格的任何偏差及理由（没有就写“无”）。
6. 五个 `*.swagger.json` 的 `info.title` 最终值。
````

---

主 agent 验收提示（不随 PR 派发）：

- 范围对照规格的文件面：多出来的文件逐个问清楚来源；`docs/design/` 下自己的在途改动不得被动过。
- 产物 diff 只含注释与描述：抽查 `service.pb.go`、`service_pb.ts`、`errors.swagger.json`，并用 `git diff -- protocol/genproto sdks/ts/src/proto | grep -E '^[+-]' | grep -vE '^(\+\+\+|---)' | grep -vE '^[+-]\s*(//|\*|/\*|")' ` 看有没有非注释行。
- 自跑：`buf lint`；`buf generate` 后 `git status --short` 不出现新差异（额度允许时才跑，否则以 CI 的漂移校验为准）；`TestWellKnownErrorCodeTable`；根/`protocol`/`sdks/go` 三模块 `go build` + `go vet`；`npx tsc --noEmit`；`mise run lint`。本 PR 无 Redis 测试面，`-race` 三包不强制。
- 四条指令删除后 `buf lint` 仍为 0（主 agent 已在副本上实测，验收时在真实树上再跑一次）。
