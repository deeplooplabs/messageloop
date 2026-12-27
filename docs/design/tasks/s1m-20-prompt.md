# S1M-20 第三方实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

依赖：09–19 全部落地（**19 是最后一个代码 PR——派发须在 19 验收落地后**；本 PR 文档化 19 的 `cluster.cell_id`/`cluster.cells` 键与 WRONG_CELL 路由）、22（`73fac23`——两族批量指标补进 MustRegister 后真实可见，本 PR 把它们写进可观测性文档）。

---

````
你是 MessageLoop（Go 实时消息平台）的实现工程师。项目根目录（工作目录）：

/home/qiulin/workspace/deeplooplabs/messageloop

## 任务

独立实现 **S1M-20（文档收口：配置、集群、部署、协议、README、可观测性）**。唯一规格书（必须先通读再动文档）：

docs/design/tasks/s1m-20-docs-closure.md

这是一次**纯文档 PR**：把 11–22 号 PR 已落地的配置键、协议面、指标族、集群机制与部署指引写进六份既有文档，修复实证的旧文案错误。**零代码、零 proto、零测试文件改动。**

## 事实核查纪律（本 PR 的核心验收面）

- 每一句新文档必须锚定源码：键名/默认值/bounds 以 `internal/config/config.go` 为权威；env 键以 `cmd/server/envconfig.go` 的 `envConfigKeys` 为权威；指标名/标签/help 以 `internal/metrics/metrics.go` 为权威；断连码以 `internal/wire/disconnect.go` 为权威；协议字段号以 `proto/messageloop/client/v2/service.proto` 为权威；Redirect 帧序/拨转行为以 `internal/wire/redirect.go` + session 层发送点为权威；排空四步以 `internal/runtime`（node.go Shutdown/drain 路径）为权威。
- 不确定处 grep 源码——不猜、不照抄规格书里的行号（规格行号基于 `73fac23`，19 落地后已漂移——**一律重锚，文档内容以当前源码为准**）。
- 内嵌 YAML 样例块逐块过解析器自证（yq 或 python3 -c "import yaml,sys; yaml.safe_load(sys.stdin)"），键名必须真实存在于 config.go。
- 02-configuration 与 04-cluster 两处 cluster 键描述保持事实一致（措辞可不同，事实不矛盾）。

## 硬性约束

- 只改六份文档：`docs/developer/02-configuration.md`、`docs/developer/04-cluster.md`、`docs/developer/05-observability.md`、`docs/deployment.md`、`docs/protocol.md`、`README.md`。预计零新增文件。
- **零 .go 文件改动**（出现任何 .go 改动即违规）；`go.mod`/proto 不动。
- **不碰用户在途文件**：`docs/design/README.md` 与 `docs/design/2026-12-26-protocol-release-review.md`（注意本 PR 改的是仓库根 `README.md`，不是 docs/design/README.md——勿混淆）。`docs/design/` 内其他文件一律不动。
- 结构纪律：保持各文档既有节结构与表格列形态（02 键表四列；05 断连码六列；protocol 表格照既有形态）；不重排无关节；不改写既有正确内容——只增新键/新行/新节 + 修正实证的旧错（README「Broadcast Batching」节的「Omitting disables」整段在 S1M-18 后是错的：nil 块=默认开，显式 `enabled: false` 才关——按 18 后语义重写；02/04 的「共五个字段」过期计数一并修）。
- 不要 `git commit` / `git push`；改动留在工作树。工作树里如有别人的在途改动照「不还原、不修改、不提交」处理。

## 测试（回归自证——零行为变化）

Redis 已在 127.0.0.1:6379；DB 不取新号（零新测试）。跑一遍证明文档 PR 零破坏（结果应与基线全同）：

  go build ./... && MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/session/... ./internal/runtime/... ./pkg/redisbroker/... ./internal/config/... ./cmd/server/... ./internal/channel/... -count=1

  MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./pkg/redisbroker/ ./internal/runtime/ ./internal/session/ -race -count=1

  （SDK：`cd sdks/go && go test ./... -count=1`——根模块下 `./sdks/go/...` 会 setup-fail）

YAML 样例解析自证的输出行照贴进报告。

## 完成报告（必须交回，中文）

1. 改动文件清单（六份文档的逐文件增删行数）
2. 测试命令与输出尾行（原文粘贴）
3. 逐节新增内容的清单（每份文档新增了哪些节/行——对应规格 §1.1–§1.6 的编号）
4. 与规格的任何偏差及理由（尤其：3503 触发点的核查结论——15 之后 `DisconnectForceNoReconnect` 是否仍有实际触发面，protocol.md:547 与 05 §5 两处如何改写；04 各新机制的具体落位节号；05「只有 3511 一个按码断连指标」注记的现况结论；README Capabilities 节的核查结论；SDK 文档 07/08 的核查结论——默认不动则报告确认理由；ROADMAP/CLAUDE/AGENTS 的核查结论；clusters 键在 02/04 两处的一致性自证；YAML 样例解析自证结果）
````

---

主 agent 验收提示（不随 PR 派发）：

- 六文档逐节对规格 §1.1–§1.6 清单核销；抽样 ≥30% 新增行直接对源码锚定（键名/默认值/bounds/指标名/断连码/proto 字段号）。
- README 旧错实证修正确认（18 后 omitting=默认开）。
- 3503 两处（protocol:547 + 05 §5）语义同步一致。
- 02/04 cluster 键表一致性。
- YAML 样例过解析。
- 回归自证：build + 五树 + sdks/go + **`-race` 三包** + 双基线全同基线（零行为变化）。
- 提交形态：六文档一个 PR；**绝不把用户两在途文件带进去**（pathspec 显式列六文件）。