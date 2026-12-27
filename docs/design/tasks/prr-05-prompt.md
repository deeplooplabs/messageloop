# PRR-05 实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

依赖：PRR-01（必须已落地并验收）。与 PRR-02 并行派发——文件面不相交，双方的测试都持 `/tmp/messageloop-campaign.lock`。基线以派发时的 `main` 为准，行号有偏移以符号名为准。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录（工作目录）：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **PRR-05（频道语法定稿与 legacy presence channel 删除）**。唯一规格书（必须先通读再动手）：

docs/design/tasks/prr-05-channel-grammar.md

背景设计（只读，按编号查）：docs/design/2026-12-26-protocol-release-review.md 的 P1-1、P1-3 表的 `legacy_presence_channel` 行、§10 的 D10 与 D21。

本 PR 不改 proto、不改 SDK、不改文档。规格与本提示冲突时以规格为准。

## 动手前先读

- `pkg/topics/matcher.go` 全文重点：`IsWildcard`（:39-41）、`ErrBadTopic` 说明（:44-47）、`ValidateTopic`/`validTopic`（:105-132）、`SplitSegments`、`matchCriteria`（:185 一带）；以及同包四个 matcher 的测试（cstrie、trie、naive、inverted_bitmap——它们喂的字面量会被新语法影响）。
- `pkg/topics/namespace.go` 全文（`ValidateChannel`、`validNamespace`、`namespace_test.go:57` 的 `/` 合法用例）。
- 九处 `ValidateChannel` 调用点（规格 §2 列出）：只核对内部字面量合法，不改逻辑。
- legacy 面：`internal/runtime/node.go:1915-1930`、`:2005-2050`；`internal/channel/channel_policy.go:30-170`；`internal/config/config.go:540-550`、`:1860-1875`；`internal/occupancy/presence_event.go:1-30`；`internal/runtime/presence_test.go:495-525`；`internal/runtime/node_test.go:210-260`；`config-example.yaml:60-75`。
- `cmd/server` 的 env 键一致性测试（grep `legacy_presence` 或 `LEGACY_PRESENCE` 找到清单；MIG-M3 的 tag↔清单双向测试）。

## 硬性约束

- 只改规格 §2-§3 列出的文件与测试。proto、产物、SDK、`docs/**`、`README.md`、`ROADMAP.md`、`internal/session`（PRR-02 的面）一律不动。
- 语法规则的数字与字符集照规格：每段 1-64 个 `[A-Za-z0-9_-]`、整串 255 字节、`*`/`**` 只能是完整段、`**` 仅末段。命名空间语法不变。
- 四个 matcher 的实现零改动（校验前置即可）；`SplitSegments` 分隔符集合不动。
- 删除 legacy 开关后不保留任何兼容：`legacy_presence_channel` 成为未知配置键，Load 直接报错；不写迁移说明（文档是 PRR-15 的事）。
- 全仓普查：新语法下 grep 代码/配置/测试里的频道字面量，违规的修掉；`docs/**`、`README.md`、`ROADMAP.md`、`protocol/genproto`、`sdks` 之外若 `sdks` 里有违规字面量也只改测试数据，不改 SDK 逻辑。
- 不要 `git commit` / `git push`；改动留在工作树。工作树里 `docs/design/` 与 proto 相关的在途改动照「不还原、不修改、不提交」处理（并行还有另一个 PR 在 `internal/session` 等处工作，不碰它的文件）。临时文件只放 `/tmp`。
- 并行提示：该 PR 与你的文件面不相交但共享 `internal/runtime` 包。构建或测试报的编译错误若位于你的文件面之外（`internal/runtime/recover.go` 等），等待 30 秒重试（最多两次），仍失败才写进报告。
- gofmt 你改动的文件。
- 测试命令（Redis 已在 127.0.0.1:6379；**DB 不取新号——同包顺序复用，每测 FlushDB，无 t.Parallel**；凡用到 Redis 的 go test 命令包在 `flock -w 3600 /tmp/messageloop-campaign.lock -- ` 里执行，另一个并行的 PR 也在用这把锁）：

  MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./pkg/topics/... ./internal/channel/... ./internal/config/... ./cmd/server/... -count=1
  MESSAGELOOP_TEST_REDIS_REQUIRED=1 flock -w 3600 /tmp/messageloop-campaign.lock -- go test ./internal/runtime/... -count=1
  go build ./... && go vet ./...
  (cd protocol && go build ./...)
  (cd sdks/go && go build ./...)
  (cd _examples/chatroom && go build ./...)
  golangci-lint run

  不需要跑全量 `go test ./...`、jest 或 `buf generate`，验收由主 agent 负责。

## 完成报告（必须交回，中文）

1. 改动文件清单（含新增/删除的测试）。
2. 上面每条命令的输出尾行（原文粘贴）。
3. 对外事实变化清单（供 PRR-15 写文档）：定稿后的频道语法（自足表述）、`legacy_presence_channel` 已删除、被新语法拒绝的既有形态。
4. 字面量普查结果：检查了哪些范围、发现并修掉哪些违规字面量（file:line）。
5. 与规格的任何偏差及理由（尤其：`ErrBadTopic` 文案的最终措辞、env 键清单的对账数字、matcher 测试里被新语法影响的字面量处理）。
````

---

主 agent 验收提示（不随 PR 派发）：

- 范围对照规格文件面；`internal/session`、`internal/serverapi`、`internal/runtime/recover.go` 不得有改动（PRR-02 的面；`internal/runtime/node.go` 与两个测试文件除外）。
- 自跑：`pkg/topics`/`internal/channel`/`internal/config`/`cmd/server` `-count=1` + `internal/runtime`（持锁）+ `-race` 三包 + 三模块 build + `mise run lint`。
- 抽查：`a*b`、`/`、65 字符段、256 字节整串均被拒；`a.*`、`a.**`、64 字符段、255 字节均通过；`git grep '__presence'` 在 docs 外零命中；env 键清单测试绿。
