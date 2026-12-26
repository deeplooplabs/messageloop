# S1M-13 第三方实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

依赖 S1M-10（`f0c6916` 已提交）+ S1M-11（落地后派发本 PR——你的树已含 11 的全部改动；行号以你的树为准，规格里的行号是 11 之前的锚，先 grep 重锚再动手）。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录（工作目录）：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **S1M-13（resume 检查点 `max(S,H,C)`、offsets HASH、恢复三值——含 B1 §7.3）**。唯一规格书（必须先通读再改代码）：

docs/design/tasks/s1m-13-resume-checkpoint.md

背景设计（只读）：docs/design/2026-12-26-million-connection-cluster.md §3.2 快照与偏移（238-243）、resume 检查点（245-263）、键布局（137）、§3.7（429）、§10 评审点 3（806）；docs/design/delivery-offset-semantics.md §7.3（三值区分，383-405；含跨毫秒假性 HeadTrimmed 裁决段）、§5.4 缺口清单。

## 动手前先读

- `internal/runtime/recover.go` 全文（`recoverSubscription` :199-332、`recoveryCursor` :345-388 的 resume 分支 :351-365——本 PR 的核心替换点、`recoverySkip` :394-429 双门、`finishRecovery` :478-505 的 position 回显）
- `internal/runtime/cluster_resume.go`（`resumeRemoteSession` :33-168：两个前置 GET :39/:64 与逐值 nil 语义——熔合读的改造点；接管/回滚规则不动）
- `internal/runtime/cluster_state.go`（`syncClusterSessionState` claim-first :267-307、`clusterSessionSnapshot` 的偏移抽取 :517-529——offsets 抽取共用 helper 的来源、`defaultClusterSessionSnapshotTTL` :14-18）
- `internal/cluster/state.go`（`ClusterSessionSnapshot` :53-78——`FlushedOffsets` 瞬态字段加在这里；可选接口面（SessionStateClaimer 家族）与 noop 模式——`internal/runtime/cluster_state.go` 顶部）
- `pkg/redisbroker/cluster_directory.go`（`sessionOffsetsKey` :200、release 脚本 KEYS[3] :644-668——DEL 已接好；HGETALL/写入面从 :583 家族风格起）
- `internal/session/session.go`（`Detach` :381——detach 写的挂点；`armDetachExpiry` :405 的窗口语义只读不收）、`internal/session/fake_runtime_test.go`（Runtime 接口的 in-package fake——新方法同步实现）、`internal/runtime/session_runtime.go`（nodeRuntime 适配面）
- `internal/runtime/node.go`（Node 字段/生命周期——flush 循环的启动/停止挂点；串行链 03→10→11→13 的既有改动风格）
- `internal/config/config.go`（ClusterConfig :56-95 与 Validate cluster 段 :900-936——10/11 键的形态）、`cmd/server/envconfig.go`、`cmd/server/main.go`（`clusterDurationOr` :236-279 注入区——10/11 的教训：全链路注入）
- `internal/cluster/sim/`（11 落地后的镜像形态——offsets 镜像照它接）
- 上述文件既有测试 + `internal/runtime/cluster_offsets_test.go`（`:289` server-offset-wins、`:330` missing-offset-skip——断言适配面）+ `internal/runtime/recover_test.go`（recoveryCursor 家族）+ `pkg/redisbroker/cluster_scripts_test.go`（脚本谓词矩阵风格）

## 硬性约束

- 只改规格 §2-§6 范围的文件与其测试：`internal/runtime/{recover,cluster_resume,cluster_state,node,session_runtime}.go`、`internal/cluster/state.go`（+ contracts.go 如需接口面）、`internal/cluster/sim/`、`pkg/redisbroker/cluster_directory.go`（+ 脚本与测试）、`internal/session/session.go`（Detach 挂点）+ `internal/session/fake_runtime_test.go`（fake 同步实现）、`internal/config/config.go`、`cmd/server/envconfig.go`、`cmd/server/main.go`（配置注入——**规格 §5 明确要求**）+ 测试文件。
- **`internal/session/hub.go`、`internal/session/session.go` 的结构面不动**（串行链 03→04→17 保持；本 PR 对 session.go 只加 Detach 写入挂点调用）；`DeliveredOffset` 字段只加注释澄清（B1 §7.1），不改名。
- 规格 §7 非目标之外一件不做（尤其：不做 `MergeMaxWrittenOffset` Hub 入口——那是 17；不动 presence 成员键模型——12；不动 resume 限流——14；`TestSubscribe_RecoverRedisHistory` 的同毫秒重试夹具保持原样）。
- 既有测试的改动仅限规格 §6 列出的适配面；断言属性转移必须等价存在（skip 谓词改"S、H、C 皆缺才 skip"，不是删断言）。
- 工作树里 `docs/design/README.md` 一行与 `docs/design/2026-12-26-protocol-release-review.md` 是别人的在途改动——不还原、不修改、不提交。
- 不要 `git commit` / `git push`；改动留在工作树。
- gofmt 你改动的文件。
- 测试命令（Redis 已在 127.0.0.1:6379；新测试 DB 避开 9-15）：

  MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/runtime/... ./pkg/redisbroker/... ./internal/session/... ./internal/config/... ./cmd/server/... -count=1

  加 `go build ./...` 全绿 + `golangci-lint run` 0 issues + 基线复跑（`go test ./internal/runtime/ -run '^$' -bench BenchmarkResumeRemote -benchtime=5x`、`go test ./pkg/redisbroker/ -run '^$' -bench BenchmarkRedisBrokerPublish -benchtime=100x`——须 MESSAGELOOP_TEST_REDIS_REQUIRED=1）。

## 完成报告（必须交回，中文）

1. 改动文件清单（含新增）
2. 测试命令与输出尾行（原文粘贴；含基线复跑输出行）
3. 与规格的任何偏差及理由（尤其：`GetSessionResumeState` 熔合读的最终形态与 legacy 回退；`WriteSessionOffsets` 的签名；变化判定的实现（已刷值表 vs 脏集合）与内存量级；flush 循环的启动/停止挂点；`recoveryCursor`/`recoverySkip` 双门的一致性来源；指标取舍）
````

---

主 agent 验收提示（不随 PR 派发）：

- `max(S,H,C)` 谓词矩阵：8 组合 × epoch 一致/不一致 + C 的 epoch 移植分支；三者皆缺才 skip（§10:806 断言更新）。
- 三值：gap（含 epoch reset）回显 `preReplayCheckpoint`；空批回显 = preReplay；全批 truncated = lastWritten；`RecoverComplete.position` 不越洞。
- offsets HASH：detach 写（0 值省略 + PEXPIRE，失败不阻断 Detach）；interval 批量（变化才写、稳态零命令、0 只关周期）；release DEL（既有）。
- 熔合读一次往返（lease+snapshot+offsets）逐值 nil 语义不变；接管/回滚/死主绕过规则零改动（§3.2:179）。
- 配置全链路注入（main.go/Node 启停）；串行链不动 hub.go/session.go 结构面。
- 既有断言适配等价（`:289`/`:330` 家族 + B1 §8 Snapshot-wins 例）。
- 基线不回退。