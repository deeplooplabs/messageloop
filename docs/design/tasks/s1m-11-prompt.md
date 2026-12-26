# S1M-11 第三方实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

依赖 S1M-10（`f0c6916` 已提交）：claim/release 脚本与 owner 集合、`ReleaseClusterSessionState` 会话面、`resume_window` 与 Detach 计时全部就位。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录（工作目录）：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **S1M-11（三段式死亡清理、节点自审、节点租约 TTL 与稳定窗口）**。唯一规格书（必须先通读再改代码）：

docs/design/tasks/s1m-11-death-cleanup-audit.md

背景设计（只读）：docs/design/2026-12-26-million-connection-cluster.md §3.2 节点死亡清理（198-212）与节点自审（214-224）、§3.3 检测（278-281）、§3.8（cluster_orphan_sessions / cleanup_lag_seconds）、§7 仿真（735-740）与集成（744-745）。

## 动手前先读

- `internal/runtime/cluster_repair.go` 全文（repairer 结构 :74-101、loop :155-200、repairUserIndex :264-270、OnLeave 处理体 :395-430、成员扫描周期 :17-40）
- `internal/runtime/cluster_state.go`：`clusterNodeLeaseManager`（:549-720：Start/renewOnce :703/recordRenewal :609/renewEscalationThreshold :586）、`syncClusterSessionState`（10 的 claim-first，:230-270）、`deleteClusterSessionState`（:388-401 release 断言）
- `internal/runtime/cluster.go`（NewCluster 的 deps 接线 :18-60、manager/repairer 构造）
- `internal/session/session.go`：`disconnectFenced`（10 删除后等价面在哪儿——grep）、`armDetachExpiry`（405-420，phase 3 的窗口语义对齐）、`SessionDetached`
- `pkg/redisbroker/cluster_directory.go`：`ownerSessionsKey`（:119）、`releaseSessionStateScript`（:565-578）、`ListSessionLeases`（SCAN 面）、`GetSessionLeases`（MGET）
- `pkg/redisbroker/presence_redis.go`（成员键/频道集合模型、presenceRemoveScript）与 `internal/occupancy`（合成 leave 的现行事件面——grep onSyntheticLeave）
- `internal/config/config.go`（ClusterConfig :56-79、Validate 的 cluster 段）、`cmd/server/envconfig.go`、`cmd/server/main.go`（NewCluster/NewNode 接线区 :57-70）
- `internal/runtime/cluster_sim.go`（sim 场景面——三段式接力与零 SCAN 断言的挂点）
- 上述文件既有测试 + `pkg/redisbroker/cluster_scripts_test.go`（脚本级谓词矩阵的家族风格）

## 硬性约束

- 只改规格 §2–§6 范围的文件与其测试：`internal/runtime/cluster_repair.go`、`cluster_state.go`、`cluster.go`、`node.go`（如需 hub 快照面）、`internal/session/**`（仅在 fence/孤儿处理需要会话面时）、`pkg/redisbroker/cluster_directory.go` + 新接口实现与脚本、`internal/cluster/contracts.go`（新可选接口 + `sim/directory.go` 镜像）、`internal/runtime/cluster_state.go`（noop）、`internal/config/config.go`、`cmd/server/envconfig.go`、`cmd/server/main.go`（配置注入接线——**规格 §5 明确要求，不留 10 的缺口**）+ 测试文件。
- 规格 §7 非目标之外一件不做（尤其：不动 presence 成员键模型——phase 2 用现行 `presenceRemoveScript`；不动收件箱 MAXLEN；不动排空）。
- 既有测试的改动仅限规格 §6 列出的适配面；**断言属性转移必须在新断言里等价存在**（最终状态一致 / owner-exact / 幂等——不是即时删除的旧断言）。
- 工作树里 `docs/design/README.md` 一行与 `docs/design/2026-12-26-protocol-release-review.md` 是别人的在途改动——不还原、不修改、不提交。
- 不要 `git commit` / `git push`；改动留在工作树。
- gofmt 你改动的文件。
- 测试命令（Redis 已在 127.0.0.1:6379；新测试 DB 避开 9-15）：

  MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/cluster/... ./pkg/redisbroker/... ./internal/runtime/... ./internal/session/... ./internal/config/... ./cmd/server/... -count=1

  加 `go build ./...` 全绿 + `golangci-lint run` 0 issues + 基线复跑（`go test ./internal/runtime/ -run '^$' -bench BenchmarkResumeRemote -benchtime=5x`、`go test ./pkg/redisbroker/ -run '^$' -bench BenchmarkRedisBrokerPublish -benchtime=100x`——须 MESSAGELOOP_TEST_REDIS_REQUIRED=1）。

## 完成报告（必须交回，中文）

1. 改动文件清单（含新增）
2. 测试命令与输出尾行（原文粘贴；含基线复跑输出行）
3. 与规格的任何偏差及理由（尤其：SessionStateCleaner 接口的最终形态与段循环拆分；ListOwnerSessions 的迭代器形态；lastRedisErrorAt 的挂点；注册时间戳的取法；cleanup 记录/锁的脚本化程度；sim 三段式接力的注入面）
````

---

主 agent 验收提示（不随 PR 派发）：
- 三段式：锁 + 记录先行 + 段内幂等 + owner-exact + 接力续跑（sim 断言）；只遍历死主 owner 集合（零全量 SCAN）。
- 自审三分支 + repairUserIndex 删除 + projection 重发布/回收保留。
- TTL 20s / 续期 TTL/4 / 成员扫描 2s（jitter 保留）/ 稳定窗口阻断 OnLeave。
- 配置全链路注入（main.go/cluster.go 的构造处——无「解析不生效」）。
- 既有断言属性转移等价（非即时删除 → 终态一致 + 幂等）。
- 基线不回退。