# S1M-09 第三方实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

依赖 —（串行前序：S1M-07 已提交 `fce88c4`）。在当前工作树状态上开做（树里只剩两条不属于本任务的未提交改动，见硬性约束）。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录（工作目录）：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **S1M-09（目录接口与三个脚本 + 键前缀 `ml:`）**。唯一规格书（必须先通读再改代码）：

docs/design/tasks/s1m-09-directory-scripts.md

背景设计（只读）：docs/design/2026-12-26-million-connection-cluster.md §3.2 键布局与生命周期（127-197）、§4 键前缀裁决（488）、§5.3 升级/回滚窗口（675-676）、§7 单元谓词矩阵（730）。

## 动手前先读

- `internal/cluster/contracts.go:70-91`（SessionDirectory 现有方法面）与 `state.go:29-110`（lease/snapshot 结构、`SessionStateCompareAndSwapper` :97-99、`SessionLeaseVersionAllocator` :101 的语义注释）
- `pkg/redisbroker/options.go` 全文（9-41 全部 `ml2:` 常量 + `NewOptions` 的 cluster 模式切换 112-125）
- `pkg/redisbroker/cluster_directory.go`：键函数（82-110）、lease-only CAS 方法（131-155）、state CAS 脚本（233-306）与方法（341-360）、`deleteSessionLeaseIfOwnerScript`（436-476，release 的 owner-exact 语义蓝本）、用户索引读写（520-565）
- `internal/cluster/sim/directory.go` 全文（内存模型 + S1M-03 的批量读 :198）
- `internal/runtime/cluster_state.go`（noopSessionDirectory，含 03 的 GetSessionLeases noop）
- `pkg/redisbroker/keyprefix_test.go`（期望键清单的形态）、`cluster_command_bus_test.go:217-251`（requireCommandBusRedis / SkipOrFatal 模式）、`history_test.go:47-58`
- 既有 Redis 目录集成测试（cluster_directory_test.go / cluster_directory_batch_test.go）

## 硬性约束

- 只改规格 §2–§5 范围的文件：`internal/cluster/contracts.go`、`internal/cluster/state.go`（仅注释：CAS 的 leaseTTL 自 09 起被忽略）、`internal/cluster/sim/directory.go` + 其测试、`internal/runtime/cluster_state.go`、`pkg/redisbroker/options.go`、`pkg/redisbroker/cluster_directory.go`、`pkg/redisbroker/keyprefix_test.go`、新脚本测试文件、以及 `grep -rn "ml2:" docs/developer docs/protocol.md` 的全部命中处（键表/键名换 `ml:`；`docs/design/**` 不改——那是裁决叙述）。
- **不做调用方切换**：`internal/runtime/node.go`、`cluster_resume.go`、`internal/session/**`、`cmd/**`、`sdks/**`、`internal/wire/**` 一律不碰（注册/注销切换、每 ping 刷新删除是 S1M-10）。新接口先无人调用（10 切换），三后端实现 + 测试是本 PR 的全部。
- 工作树里 `docs/design/README.md` 的一行与 `docs/design/2026-12-26-protocol-release-review.md` 是别人的在途改动——不还原、不修改、不提交。
- 不要 `git commit` / `git push`。
- gofmt 你改动的文件。
- 测试命令（Redis 已在 127.0.0.1:6379）：

  MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/cluster/... ./pkg/redisbroker/... ./internal/runtime/... -count=1

  加 `go build ./...` 全绿。既有测试除 keyprefix 期望清单外**零改动**。
- 新测试的 Redis DB 用 10（11-15 已被既有套件占用：11 publish bench、12 command bus、13 directory batch、14 cluster atomic/phase-A、15 cluster integration）。

## 完成报告（必须交回，中文）

1. 改动文件清单（含新增）
2. 测试命令与输出尾行（原文粘贴）
3. 与规格的任何偏差及理由（尤其：两个 CAS 脚本同语义扩展的实现形态；claim 的 owner-set TTL 参数化；release 的 KEYS[5] 空用户处理；DB 选择；docs 的 ml2: 命中清单）
````

---

主 agent 验收提示（不随 PR 派发）：
- 谓词矩阵对真实脚本全覆盖（claim 三分支 / CAS 转移挪集合 / release 三态）；两个 CAS 脚本同语义复核。
- owner 集合键 `ml:cluster:owner:` 避开节点租约 SCAN 前缀（§3.2:142 论证）。
- epoch 键 RENAME 升级窗口场景断言（旧前缀在场 → RENAME → 新前缀读取不变）。
- keyprefix 期望清单含 cluster 模式形态与命令总线三前缀；`grep -rn "ml2:" docs/developer docs/protocol.md` 清零。
- 调用方零改动复核（node.go/cluster_resume.go/session 无 diff）。
- sim/noop 语义 + 03 的批量读保留。