# S1M-21 第三方实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

依赖：07（harness `fce88c4`：12 旗标 + JSON 报告面）、09-19、22 全部落地；**20（文档一致基线——先落）**；**08 号（基线校准）从未落地——其标定职责并入本 PR**（规格 §2c）。硬件现实：本机 14 GiB（可用 ~5.5 GiB）+ 8 核 + 用户在用——35 万/100 万/24 h 全量不可行，本 PR 是「工具与断言全量 + 本机等比战役 + 全量 runbook」的拆形（规格 §1.4 条问题、§2 全节）。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录（工作目录）：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **S1M-21（全部场景压测与长稳——含 08 号基线标定的并入）**。唯一规格书（必须先通读再动手）：

docs/design/tasks/s1m-21-loadtest-longrun.md

这是一次「工具扩展 + 本机等比战役 + 全量 runbook」的拆形 PR：把设计 §7 压测矩阵的断言面全量落进 `cmd/loadgen`（presence 断言/服务端指标抓取/事件标记/周期 checkpoint），在本机可行规模上跑通七场景等比版（断言口径不变、门禁数字外推论证），并把标定阶梯（并入的 08 号职责——回填 §1.2 包络假设的实测）与全量门禁 runbook 写成报告。**服务端代码零改动**（实测暴露缺陷即登记不修）。

## 动手前先读

- `cmd/loadgen/main.go` + `cmd/loadgen/README.md` + `loadgen_test.go`（07 号 harness 全貌：12 旗标 / runStats 与报告结构 / churn 的 Server API 面在哪 —— 你的扩展以它为基）
- `sdks/go/client.go` 的 `OnPresence` / `OnMessage` / 自动重连面（06 号 `allowRedirect` 端点拨转 + `retry_after` 遵循——排空场景的 SDK 行为）
- `docs/design/2026-12-26-million-connection-cluster.md` §7（726-764 全节）、§1.2（容量包络——你的标定阶梯回填对象）、:618-623（M2-M6 门禁数字）
- `internal/metrics/metrics.go`（你抓取的服务端指标名——`presence_batch_flush_seconds` 族 / `messageloop_recovery_*` / 断连码族——**只读**）
- `docs/testing/phase-a-final-review.md`（报告模板形态：Target commit/Scope/Evidence 标签/Verification performed）
- 22 号（presence 攒批——`internal/runtime/presence_batcher.go`）与 19 号（Cell——多 Cell 战役面 runbook 引用）的落地形态
- `config-example.yaml` / 双节点示例（`config-node*.yaml`——战役脚本的服务器配置基样）

## 硬性约束

- 只改 `cmd/loadgen/`（+ 新增 loadgen 文件与测试）与 `docs/testing/` 新文件；**服务端代码/proto/`go.mod` 依赖面零改动**（`go.mod` 指根模块——loadgen 在根模块内；Prometheus 文本解析自写最小子集——引库即偏差报告）。`sdks/go` 只读（公开 API 面）。
- **本机内存护栏**：战役总预算（服务端+客户端+Redis）≤ 4 GiB——先标定（§2c 阶梯）后选规模；**不跑 24 h 全量**（长稳本机等比有界——时长你定形并报告）；**不与用户在用机器争 CPU**（战役跑前 `ps`/`free` 检查并记录当前负载；发现重负载则缩规模或错峰）。
- **Redis 隔离**：战役 Redis 独立实例（docker 独立端口/容器或独立 `redis-server`；**不得**用 127.0.0.1:6379 默认实例的测试 DB 跑战役——0-15 全是测试分配号；你的战役实例端口与 DB 策略定形并报告）。
- 不碰用户在途文件：`docs/design/README.md`、`docs/design/2026-12-26-protocol-release-review.md`、`docs/design/2026-12-27-lynx-to-igniti-migration.md`；`docs/design/` 其他文件一律不动（20 号后的文档一致基线）。
- 不要 `git commit` / `git push`；工作树里别人的在途改动照「不还原、不修改、不提交」处理。
- gofmt 你改动的文件。
- 测试命令（回归电池——loadgen 扩展不碰服务端但门禁照跑；Redis 127.0.0.1:6379 测试实例；DB 不取新号）：

  go build ./... && golangci-lint run 0 issues && go test ./cmd/loadgen/ -count=1

  MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/session/... ./internal/runtime/... ./pkg/redisbroker/... ./internal/config/... ./cmd/server/... ./internal/channel/... -count=1

  MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./pkg/redisbroker/ ./internal/runtime/ ./internal/session/ -race -count=1

  （SDK：`cd sdks/go && go test ./... -count=1`——根模块下 `./sdks/go/...` 会 setup-fail）

  基线复跑不回退：`go test ./pkg/redisbroker/ -run '^$' -bench BenchmarkRedisBrokerPublish -benchtime=100x`、`go test ./internal/runtime/ -run '^$' -bench BenchmarkResumeRemote -benchtime=5x`（MESSAGELOOP_TEST_REDIS_REQUIRED=1）。

## 完成报告（必须交回，中文）

1. 改动文件清单（含新增）
2. 测试命令与输出尾行（原文粘贴；含 -race、SDK、基线行）
3. **标定表**（并入的 08 号职责：每连接服务端 RSS / 每连接 Redis 命令率（memory vs redis broker 对照）/ 扇出比 / 发布上限 / resume 基线——1k→N 阶梯原始数据）
4. **七场景逐条**：旗标组合（可复跑命令行）/ 断言口径对照 §7 表 / 本机等比实测值 / 门禁数字（35 万/100 万）外推论证（假设显式）/ 差距登记
5. 与规格的任何偏差及理由（尤其：presence 断言的形态（gen 单调/本人过滤/孤儿口径）；`/metrics` 解析的形态（自写子集 vs 引库——若引库报告偏差）；事件标记的取舍（键 vs .log 时间戳对齐）；`-checkpoint` 行的形态；多端点分派的定形（LB 文档化 vs `-endpoints` 键）；`-scenario` 预设键的取舍；节点 kill/故障转移/排空/双 Cell 的编排形态（脚本 vs 手工步骤文档化）；战役 Redis 实例隔离形态（端口/DB）；长稳本机等比时长；runbook 的落位与结构；暴露的服务端缺陷登记（若有——只登记不修）；发现显著偏离设计包络假设的项）
````

---

主 agent 验收提示（不随 PR 派发）：

- 断言口径逐条对 §7 七场景表核销；门禁数字外推论证的假设显式性。
- 标定表量级合理性（每连接内存毫 KB 级 / 命令率每秒每连接 <1 级——对 §1.2 假设显著偏离有显式标注）。
- 服务端零改动核查（diff 面只有 cmd/loadgen + docs/testing）；`go.mod` 零新依赖。
- Redis 隔离核查（战役实例不占 6379 测试面）；本机负载护栏的证据（跑前检查记录）。
- loadgen 单测纯函数面；报告 Evidence 标签与 .log 伴随；runbook 的 M6 完整性（35 万与 100 万口径节点数/Redis/LB/断言读数位置）。
- 回归电池：五树 + **`-race` 三包** + sdks/go + 双基线 + lint 0。
- 提交形态：`cmd/loadgen/` + `docs/testing/` 一个 PR；**绝不带用户三在途文件**（pathspec 显式列文件）。
- 本机长稳的等比时长与漂移可见性（checkpoint 行可拼曲线）；24 h 全量明确留 runbook。