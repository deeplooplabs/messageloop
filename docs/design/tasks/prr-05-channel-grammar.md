# PRR-05 规格 — 频道语法定稿与 legacy presence channel 删除

| 字段 | 值 |
| --- | --- |
| 状态 | 已验收（2026-12-27；留在工作树未提交） |
| 设计依据 | [协议发布前审查](../2026-12-26-protocol-release-review.md) §4.1 P1-1；§6 P1-3 表的 `legacy_presence_channel` 行；§10 D10（选项 A）、D21；§11 |
| 依赖 | PRR-01（先落地；本 PR 不改 proto、不重新生成产物） |
| 文件面 | `pkg/topics/{matcher,namespace}.go` 与其测试、`internal/channel/channel_policy.go`、`internal/config/config.go` 与其测试、`cmd/server` 的 env 键一致性测试、`internal/runtime/node.go`（legacy 分支）、`internal/runtime/{presence,node}_test.go`、`internal/occupancy/presence_event.go`（注释）、`config-example.yaml` |

## 1. 目标与边界

两件事：频道语法定稿（D10-A）——发布后无法再收紧，这是最后的机会；删除内测期的 legacy presence channel（D21 的一部分）——它发布后就是永久的第二套线上格式，且用了 `/`，与定稿语法冲突。

不改 proto、不改 SDK、不改文档（`README.md:282`、`ROADMAP.md:82`、`docs/developer/02-configuration.md` 的 legacy 表述留给 PRR-15）。不要求向后兼容：配置里的 `legacy_presence_channel` 键删除后，带着旧键启动直接报未知键错误，不保留任何过渡。

## 2. 频道语法定稿（D10-A / P1-1）

现状：`validTopic`（`pkg/topics/matcher.go:119-132`）只查非空段与 `**` 的位置，段内字符与长度不限（注释明说 `a*b` 合法、按字面量匹配）；`validNamespace`（`pkg/topics/namespace.go:77-91`）已有 `[a-z0-9-]{1,32}` 且首尾不为 `-`。

定稿规则：

- 段（以 `.` 或 `:` 分隔，见 `SplitSegments`）要么是完整的 `*`，要么（仅在末段）是完整的 `**`，要么是 1 至 64 个 `[A-Za-z0-9_-]` 字符。内嵌的 `*`（如 `a*b`）自此非法。
- `ValidateTopic` 与 `ValidateChannel` 各自拒绝总长超过 255 字节的输入（两个入口都会被 broker 与会话面直接调用，各自把关）。
- `**` 只能是完整末段——既有规则，保持。
- 命名空间语法不变（`[a-z0-9-]{1,32}`、首尾不为 `-`）。
- 通配与否不影响语法合法性：`*`/`**` 作为完整段对订阅模式合法；发布到通配频道是否被路由按现状，本 PR 不改。

落点：

- `validTopic` 加每段字符集与长度检查；删掉「`a*b` keeps its literal-match semantics」的注释与语义。`ErrBadTopic` 的说明（`matcher.go:44-47` 一带）补字符集、段长与总长。
- `IsWildcard`（`:39-41`）不动实现，注释更新：经校验的输入里 `*` 只会以完整段出现。
- `pkg/topics` 测试：接受/拒绝表——`a*b` 拒、`a.b-c_d` 收、65 字符段拒、64 收、整串 255/256 边界、`/` 拒、空段拒、`a.**` 收、`a.**.b` 拒；`ValidateChannel` 与命名空间的组合。`namespace_test.go:57` 的 `"acme:chat.room1/__presence"`（注释称 `/` 合法）改为拒绝用例。
- 全仓字面量普查：对新语法 grep 代码、配置与测试里的频道字面量（`_examples`、`cmd/loadgen`、`configs/`、各测试），违规的改掉；`docs/**`、`README.md`、`ROADMAP.md` 除外（PRR-15）。九处 `ValidateChannel` 调用点（`internal/authz/authorizer.go:244`、`internal/channel/interest.go:55`、`internal/config/config.go:1832`、`internal/serverapi/scope.go:324/:357/:453`、`internal/session/hub.go:114`、`internal/stream/broker_memory.go:281/:394/:424`、`pkg/redisbroker/redis.go:577/:680/:755`）核对既有内部字面量不被拒绝，不改逻辑。

## 3. 删除 legacy presence channel（D21 部分）

伴生频道 `<channel>/__presence` 的全部发布路径与开关：

- `internal/runtime/node.go`：`presenceChannel` 助手（`:1921` 返回 `ch + "/__presence"`）与两处 `if n.ChannelPolicy(ch).LegacyPresenceChannel` 分支（`:2010`、`:2045`，join/leave 的伴生发布）。`:1927` 的注释一并删。
- `internal/channel/channel_policy.go`：`ChannelPolicySpec.LegacyPresenceChannel` 字段（`:38`）、内部 `legacyPresenceChannel`（`:88` 一带）与两处装配（`:107`、`:160-161`）。
- `internal/config/config.go`：`LegacyPresenceChannel *bool`（`:546`，带 `legacy_presence_channel` tag）与策略校验里的引用（`:1867`）。
- `cmd/server` 的 env 键一致性测试（MIG-M3 的 tag↔清单双向测试）：删去对应键，清单与字段数对账。
- `internal/occupancy/presence_event.go:16`：注释里 legacy 伴生路径的表述删去，结构体保留。
- 测试：`internal/runtime/presence_test.go:502-522`（legacy 伴生用例；`:521-522` 断言 `a.**/__presence` 被拒的两行可并入语法测试后删除）、`internal/runtime/node_test.go:215-219` 的 `TestNode_LegacyPresenceJoin_DistinctMessageIDs` 整个删除。
- `config-example.yaml:69`：注释行 `# legacy_presence_channel: false` 删除。
- 收尾自查：`git grep -n '__presence\|legacy_presence\|LegacyPresence'` 在 `docs`、`README.md`、`ROADMAP.md`、`protocol/genproto` 之外为零命中。

## 4. 测试与验收

    MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./pkg/topics/... ./internal/channel/... ./internal/config/... ./internal/runtime/... ./cmd/server/... ./internal/session/... -count=1
    go build ./... && go vet ./...
    (cd protocol && go build ./...)
    (cd sdks/go && go build ./...)
    (cd _examples/chatroom && go build ./...)
    golangci-lint run

主 agent 验收另跑 `-race` 三包与 `mise run lint`（持锁，不与实施子代理重叠）。

## 5. 非目标

- proto、产物、SDK、`docs/**`、`README.md`、`ROADMAP.md`（PRR-15；`ROADMAP.md:82` 关于 `__presence` 的行随勘误更新）。
- 发布到通配频道的路由语义、`SplitSegments` 的分隔符集合、matcher 实现（cstrie/trie/inverted_bitmap 的匹配逻辑零改动）。
- `PATTERN_NOT_ROUTABLE` 等错误路径（语义不变）。
