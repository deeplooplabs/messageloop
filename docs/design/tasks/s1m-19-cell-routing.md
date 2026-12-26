# S1M-19 规格 — Cell 配置、WRONG_CELL 与 resume 路由

| 字段 | 值 |
| --- | --- |
| 状态 | 待实施（规格完成；**派发须在 S1M-22 验收落地后**——config/cmd/client.go 文件面重叠串行。行号基于 `9ee3a40`，22 落地后 grep 重锚） |
| 设计依据 | [百万并发集群设计](../2026-12-26-million-connection-cluster.md) §3.6:387-399 全节（Cell 定义/连接路由/resume 路由/预路由注记/Server API 不变/proxy-registry 随 Cell 隔离/**不变量：一个命名空间恰好属于一个 Cell**）、:692-696（Cell PR 行：4 Cell 百万稳态与跨 Cell resume 的验收属 21 号压测）、:435-436（配置表：`cluster.cell_id` 缺省 `default`、`cluster.cells` 条目形态）、:407-408（proto：`Connect.cell_id`/`Connected.cell_id` 均已落）、:147/:155（proto：`REDIRECT_REASON_WRONG_CELL = 2`、`Redirect.endpoint` 字段）、:502-503（05/06 已落协议与 SDK 回带）、:516（PR 表：Cell 配置、WRONG_CELL 与 resume 路由——0.6 人周 R2，依赖 05/06/14）、:622（M5 门禁：两 Cell 跨 resume Redirect 回归属并恢复——1/21 号 loadgen 面）、:696（回滚：不配置 `cluster.cells` 时行为与 S1M-18 合入后完全一致）、:717（风险行：配置重叠→校验+启动告警） |
| 依赖 | S1M-05（proto 面全落：`Connect.cell_id`=8、`Connected.cell_id`=6、`WRONG_CELL`=2、`endpoint` 字段）、06（SDK `cell_id` 回带已落——`allowRedirect` 的端点拨转已支持）、14（`9ee3a40` 前身 `44c512c`：SERVER_BUSY 拒包帧序先例——WRONG_CELL 同形多一个 endpoint）、15（`Redirect` 助手族 + `redirects_sent_total{reason}` 值空间已留 wrong_cell） |
| 列车 | R2（0.6 人周；文件面：`internal/config/config.go` + 测试、`cmd/server/{envconfig,main}.go`、`internal/session/client.go`（连接/resume 两路由检查点 + `Connected.cell_id` 回带）+ 测试、`internal/wire/redirect.go`（`WrongCellRedirect` 助手——**携带 endpoint**，与 ServerBusy/Drain 同形）+ 测试、`internal/metrics/metrics.go`（wrong_cell 计数点——值空间已留）——与 22 重叠串行（config/cmd）） |

## 1. 问题（行号 = `9ee3a40`，22 落地后重锚）

- **无 Cell 概念**：`cluster.cells` / `cluster.cell_id` 键不存在；连接与恢复都没有跨 Cell 路由——多 Cell 部署（100 万 ≈ 3-4 Cell，§3.6:389）下，被 LB 拨到错误 Cell 的会话只能得到今天的命名空间拒绝，无 endpoint 指引。
- **`WRONG_CELL` 无发送点**：proto 值 2 已落（:147——注释即「发送点 S1M-15/19」）、`redirects_sent_total` 的 wrong_cell 值空间已留（metrics.go）——但全仓无一处发送。
- **`Connected.cell_id` 未回带 / `Connect.cell_id` 未被使用**：proto 字段在（:407-408）、SDK 回带已落（06）——服务端既不在 Connected 回带本 Cell id，也不读 Connect 的回带。

## 2. 连接路由（§3.6:393）

- **检查点**：鉴权解析出命名空间后（`handleConnect` 的 authNamespace 解析——含 `serverNamespace` 静态回退路径；在 14 的准入门**之后**、`checkNamespace` 的会话边界守卫之前/同位）。`cluster.cells` 非空时按条目的 `namespaces: [glob]` 匹配解析出的**命名空间**（ns:topic 的 ns 段——不是完整频道）：
  - 命中**他 Cell** 条目 → `Redirect{WRONG_CELL, endpoint = 该 Cell 对应传输的地址}`，随即 3516 关闭（帧序同 14/15：Redirect 先、断连码后——`SendDrainRedirect` 的助手族同形 + endpoint）。
  - 命中**本 Cell** 条目或 **`cluster.cells` 未配置** → 今天路径（零变化——回滚保证 :696）。
  - **无任何条目匹配** → 设计原文「沿用现有的命名空间拒绝路径」——agent 调查今天的连接面命名空间检查形态（静态 `server.namespace` 作用域 / 会话边界守卫）后定形（归属本 Cell 继续今天路径 vs 显式拒绝）并报告——glob 语义（`pkg/topics` 的通配族 vs 独立匹配）同由 agent 定形并报告。
- **端点选择**：`endpoints: {websocket, grpc, quic, kcp}` 的条目形态——客户端实际用的传输对应地址（客户端知道自己的传输——Redirect 只带一个地址，按**本次连接的传输协议**取对应端点；agent 定形并报告）。`endpoint` 非空时 SDK 拨转（06 已落——`allowRedirect`）。
- Server API 不变（:396——调用方指向目标 Cell）。

## 3. resume 路由（§3.6:394）

- **检查点**：`handleConnect` 的 resume 判定**顶部**（本地/远端分支之前；14 的准入与排空次序在前不动）：客户端回带 `connect.CellId`（被恢复会话的 `Connected.cell_id`——全新连接不带）。它非空且 **≠ 本 Cell id** 且 **`cluster.cells` 有该 `cell_id` 条目** → `Redirect{WRONG_CELL, endpoint}` + 3516；否则（空 / 本 Cell / 无条目）走正常 resume 流程（本地与远端分支全部零改动）。
- 回滚不变量：`cluster.cells` 空 → 两条路由检查点全部直通（与 S1M-18 合入后完全一致——断言测试）。

## 4. 回带与配置（§3.6:399、:435-436）

- **`Connected.cell_id` 回带**：`finishConnect` 的 Connected 信封带本 Cell id（`cluster.cell_id`，缺省 `"default"`）。
- **键**：`cluster.cell_id`（string，缺省 `default`）+ `cluster.cells`（`[{cell_id, namespaces: [glob], endpoints: {websocket, grpc, quic, kcp}}]`——endpoints 的子键形态按传输面；envconfig 两键 + Validate（结构体解析/glob 非空/endpoints 地址可解析性按 agent 定形）。
- **Validate（不变量：399）**：`cluster.cells` 内跨 `cell_id` 的命名空间 glob **重叠拒绝**（两两相交检测——glob 语义下的重叠判定，agent 定形并报告算法）；条目内 `cell_id` 重复/空拒绝。
- **启动告警（非拒绝）**：本 Cell 的 `cell_id` 不在任一条目中 → **告警**（cmd 启动日志点——agent 落位报告；跨进程一致性无法校验——399 原文）。
- **proxy/registry 随 Cell 隔离**（:397）：agent 核查 `registry.redis` 是否已继承 broker Redis（若已是——零改动；若不是——不动，报告结论）。
- 指标：`redirects_sent_total{reason="wrong_cell"}` 在两条路由的发送点计数（与 drain/server_busy 同族）。

## 5. 测试与验收

- **连接路由**：他 Cell 命中 → Redirect{WRONG_CELL} 帧先于 3516 close（帧序断言）+ `endpoint` 断言（按连接传输取址）+ `wrong_cell` 计数；本 Cell 命中 → 正常 Connect；无条目匹配 → agent 定形语义的断言；`cluster.cells` 未配置 → 零变化（回滚断言）。
- **resume 路由**：回带他 Cell（有条目）→ Redirect + 3516；回带本 Cell → 正常 resume（本地与远端分支用例复跑）；不回带 → 正常；条目缺失的 cell_id → 正常 resume。
- **校验**：两两 glob 重叠拒绝（含通配族）；本 Cell 缺席条目 → 命中告警（日志断言）；条目形态解析用例。
- **回带**：`Connected.cell_id` = `cluster.cell_id`（含缺省 default）断言。
- **SDK**：`go test ./sdks/go/...`（06 的 cell_id 回带用例复跑 + `allowRedirect` 端点拨转的既有用例——WRONG_CELL 的端点拨转路径）。
- **门禁**：五树 suite（含 `internal/channel`）+ `go test ./sdks/go/...` + `go build ./...` + gofmt + lint 0 + **`-race` 三包** + 双基线不回退。
- **DB**：不取新号——同包顺序复用（见 [S1M-17 规格](s1m-17-nonblocking-fanout.md) §5），报告取号。

## 6. 非目标

- 20 号的部署文档与 docs 收口（`docs/deployment.md` 的 Cell 部署样例）；21 号的 4-Cell 百万稳态压测与两 Cell 跨 resume 集成（M5 门禁的 loadgen 面——1/21 号）。
- 边缘按租户预路由（:395——LB 层优化，带内 Redirect 是唯一事实来源）。
- cells 配置热加载（启动时静态）；跨进程一致性校验（无法校验——:399）。
- proxy 后端与 registry 的 Cell 隔离改动（若今天已继承 broker Redis 则零改动——agent 核查报告即可）。
- Server API 的 Cell 路由（API 面不变——调用方指向目标 Cell）。
- proto 改动（零——字段全已落）；SDK 新 API（零——06 已落）。