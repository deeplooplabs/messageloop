# S1M-12 第三方实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

依赖：S1M-11（三段式清理/存活视图，0ca6d84）、S1M-13（0ca6d84+）、S1M-16（pubsub 重构，56b9214）均已落地——你的树以 `56b9214` 为基，行号先 grep 重锚。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录（工作目录）：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **S1M-12（presence 显式化、用户索引去成员键）**。唯一规格书（必须先通读再改代码）：

docs/design/tasks/s1m-12-presence-explicit.md

背景设计（只读）：docs/design/2026-12-26-million-connection-cluster.md §3.2 Presence（226-232）与用户索引（139、236）、§8（811）、§10 变化 #8。

## 动手前先读

- `pkg/redisbroker/presence_redis.go` 全文（成员键 `memberKey` :42、索引 `indexKey` :38、`presenceRemoveScript` :78-89、`Add` :94-105（PX=PresenceTTL + 索引 Expire——本 PR 的改造点）、`Remove` :110、`Get` :120-146（SMembers + ghost 剪枝 + synLeaveHook——剪枝删除、过滤替换）、`SetSyntheticLeaveHook` :55）
- `internal/occupancy/presence.go`（`PresenceInfo` :15-21——加 NodeID/IncarnationID（omitempty）；`PresenceStore` 接口注释（Add 的 TTL 续期描述更新）；`memoryPresenceStore`）
- `pkg/redisbroker/options.go`（`defaultPresenceTTL` :50、`PresenceTTL` :92/:127——废弃删除）
- `pkg/redisbroker/cluster_directory.go`（claim 管道的成员键 `Set` :639——删除该写入；`userMemberKey` :190-194；`AddUserSession` :989；`ListUserSessions`；release 脚本 KEYS[5]=user set——零改动）
- `internal/runtime/node.go`（presence 路径：`PresenceJoin`/`SetPresenceForSession`/presence 相关函数——传 owner 字段；`cleanupDeadSessionPresence`（:1665 附近）——phase 2 显式移除，零语义改动）
- `internal/runtime/cluster_repair.go`（`alive map[nodeIncarnation]` :191/:594-600——存活视图的来源；`confirmDeparture`/GetNodeLease 复核模式——结论性复核的形态参照）
- `internal/runtime/cluster_user_index_test.go`（ExpandUserSessions 用例——owner 存活过滤的适配面）
- `internal/cluster/sim/directory.go`（用户索引镜像；presence 镜像若有的话）
- `cmd/server/main.go`（presence store 的构造接线——若需注入存活视图，列文件清单）
- 既有测试 + `pkg/redisbroker/presence_*_test.go`（TTL 续期/蒸发 ghost 用例——断言适配面）

## 硬性约束

- 只改规格 §2-§4 范围的文件与其测试：`pkg/redisbroker/{presence_redis,options,cluster_directory}.go`、`internal/occupancy/presence.go`、`internal/runtime/{node,cluster_repair}.go`（presence 路径/视图挂点如需）、`internal/cluster/sim/`、`cmd/server/main.go`（接线如需）+ 测试文件。`go.mod` 不动（无新依赖——Dockerfile 面无涉）。
- 规格 §6 非目标之外一件不做（尤其：不做 presence 攒批——22；不动 `fanOutToRecipients`——17；不动三段式 phase 2 的参数与流程——11 面；不动 pubsub.go/redis.go——16 的面）。
- 读修复只发生在「存活视图说死 + 结论性复核确认死」之后——owner 存活成员永不被剪（复核否决视图的场景必须测试钉住）。
- `presenceRemoveScript` 谓词与键布局零改动（显式移除路径唯一化后它承担全部移除）。
- 既有测试改动仅限规格 §5 列出的适配面；断言属性等价转移（TTL 蒸发 ghost → owner 死亡读修复，不是删断言）。
- 不要 `git commit` / `git push`；改动留在工作树。工作树里如有别人的在途改动（当前应无）照「不还原、不修改、不提交」处理。
- gofmt 你改动的文件。
- 测试命令（Redis 已在 127.0.0.1:6379；新测试 DB 避开 4-15——**报告取号**）：

  MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./pkg/redisbroker/... ./internal/occupancy/... ./internal/runtime/... ./internal/session/... ./internal/config/... ./cmd/server/... -count=1

  加 `go build ./...` 全绿 + `golangci-lint run` 0 issues + **`-race` 复跑**（`go test ./pkg/redisbroker/ ./internal/runtime/ ./internal/session/ -race -count=1`——主 agent 的验收电池门禁）+ 基线复跑（`go test ./pkg/redisbroker/ -run '^$' -bench BenchmarkRedisBrokerPublish -benchtime=100x`、`go test ./internal/runtime/ -run '^$' -bench BenchmarkResumeRemote -benchtime=5x`——须 MESSAGELOOP_TEST_REDIS_REQUIRED=1）。

## 完成报告（必须交回，中文）

1. 改动文件清单（含新增）
2. 测试命令与输出尾行（原文粘贴；含 -race 复跑与基线输出行）
3. 与规格的任何偏差及理由（尤其：存活视图与结论性复核注入 presence store 的最终形态；PresenceSnapshot 读路径的过滤点；owner 空的 standalone 退化语义；sim/内存 store 的镜像面；新测试 DB 取号；蒸发 ghost 用例的断言属性转移）
````

---

主 agent 验收提示（不随 PR 派发）：

- Add 无 PX + owner 字段落键；索引不再 Expire；Get 过滤只走「视图死+复核死」，复核活者不剪（测试钉住）。
- 读修复：移除走 presenceRemoveScript + 合成 leave 走 gen 序（触发源从 TTL 蒸发换 owner 死亡——断言属性等价）。
- 用户索引：claim 管道零成员键写入（:639 删除）；ExpandUserSessions 过滤 owner 死条目；AddUserSession 只 SADD。
- presenceRemoveScript 零改动；三段式 phase 2 显式扫除在新模型复跑通过。
- PresenceTTL 废弃删除（options 全链清理，无 config 键）；PresenceInfo 新字段 omitempty（旧键解码退化）。
- 电池：六树套件 + `-race` 三包 + 基线——必跑（13 的教训）。
- 基线不回退。