# MIG-I2 第三方实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

规格：docs/design/2026-12-27-lynx-to-igniti-migration.md §2.2（已获用户批准）。**依赖 MIG-I1 的模型扩展（Endpoint/Instance.Endpoints）——若工作树里 contrib/registry 尚无这些符号，按本 prompt「对接契约」一节先写死接口预期，编译对齐留给主 agent 合入序（I1→I2）。**

---

````
你是 igniti（Go 应用框架，lynx 的继任者）的实现工程师。项目根目录（工作目录）：

/home/qiulin/workspace/deeplooplabs/igniti

## 任务

独立实现 **MIG-I2：新模块 `contrib/registry-redis`——registry 的 Redis 后端（Backend + Discovery + Watcher）**。规格书（必须先通读再改代码）：

/home/qiulin/workspace/deeplooplabs/messageloop/docs/design/2026-12-27-lynx-to-igniti-migration.md §2.2

迁移背景（只读）：igniti/docs/COVERAGE.md §8（「Consul / Redis / DNS 后端未实现」——本 PR 摘除 Redis 一项）。

## 蓝本（lynx v1.21.0 源码，只读对照）

~/go/pkg/mod/github.com/lynxland/lynx/contrib/registry-redis@v1.21.0/
- redis.go 447 行（全部核心：TTL key 注册/心跳/注销、List 快照读、pub/sub 变更通知、Watcher）
- redis_test.go 355 行（hermetic 测试形态）
- conformance_test.go / integration_test.go（一致性测试与 6379 集成探测形态）
- fromconfig.go 可**不**port（igniti 配置走应用侧 config.Load，不做 fromconfig——记为偏差）

## 对接契约（MIG-I1 并行在改 contrib/registry；以下符号名是两边的对接面，一字不差）

- `registry.Instance{ID, Name, Addr, Metadata, Endpoints []registry.Endpoint}`（Endpoints 为 I1 新增）
- `registry.Endpoint{Protocol, Addr}`、`registry.Backend`（Register/Heartbeat/Deregister）、`registry.Discovery`（List/Watch）、`registry.Watcher`（Next 全量快照合并语义/Close 幂等/ErrClosed）
- 序列化：Instance（含 Endpoints）整体 JSON 存值——蓝本同形（字段名对齐 I1 终稿；若工作树已有 I1 代码则以实际字段为准）

## 交付物

1. **新模块** `contrib/registry-redis/`：`go.mod`（`module github.com/deeplooplabs/igniti/contrib/registry-redis`；require `github.com/redis/go-redis/v9` 与本地 `contrib/registry`——版本经 go.work 解析）；根 `go.work` 增加 `./contrib/registry-redis` use 条目（**这是你唯一动 go.work 的地方**）。
2. **redis.go**：`New(client redis.UniversalClient, opts ...) *Client`；`Client` 实现 igniti `registry.Backend` + `registry.Discovery`；`WithKeyPrefix(string)`、`WithTTL(time.Duration)`（负数构造期……注意 lynx 形态是无 error 的 New——保持无 error 签名则用 panically-invalid 拒绝或默认值，报告你的选择）；TTL key 续期语义、注销即删、**「caller-built client 不负责关闭」契约保留**（Close 只关自己开的 watch 会话，蓝本同形）。
3. **Watcher**：pub/sub 变更通知 + 快照读；`Next` 返回最新全量快照（快速变更合并），蓝本语义逐条对照。
4. **幂等**（registry.Backend 契约）：重复 Register 同 ID = 覆盖更新；Deregister 不存在的 ID = 成功。
5. **测试**：port 蓝本 redis_test.go（hermetic——蓝本用什么 fake 就用什么；若无 fake 则按 messageloop 惯例探测 `127.0.0.1:6379`，缺 Redis **静默 skip**——本机 6379 有真实 Redis 在跑，`redis-cli ping` 可验证）；conformance 测试对 igniti 契约适配；`go test ./... -race` 全绿。
6. **文档**：`docs/COVERAGE.md` §8 registry-redis 行（从「未实现」表摘除，按落地状态表新增一行）；`docs/DESIGN.md` registry 章节补 Redis 后端一段。

## 硬性约束

- 只新建 `contrib/registry-redis/*` + 根 `go.work` 一行 use + `docs/{COVERAGE,DESIGN}.md`；**不动** `contrib/registry/*`（另一 agent 并行在改——若它尚未提供 Endpoints 字段，代码按对接契约写好，编译对齐由主 agent 在 I1 合入后处理）。
- 不要 `git commit` / `git push`；改动留在工作树。
- gofmt；`golangci-lint run` 0 issues（新模块目录）。
- 测试命令（新模块目录）：`go test ./... -race -count=1`；根 `go build ./...`（若因 I1 未合入而红，报告即可，不算你的失败）。

## 完成报告（必须交回，中文）

1. 改动文件清单（含新增）
2. 公开 API 终稿（New/选项/Client 方法面——供 messageloop M2 对接）
3. 测试命令与输出尾行（原文粘贴，含 -race；标注 hermetic/集成两类的实际运行情况）
4. 与蓝本的偏差及理由（尤其：fromconfig 不 port、TTL/KeyPrefix 默认值、幂等实现点、序列化字段、watch 会话生命周期与 Close 契约）
````

---

主 agent 验收提示（不随 PR 派发）：

- 幂等三态（重复注册覆盖/注销不存在成功/心跳续期）用例钉死；caller-built client 不被关闭（断言）。
- Watcher 快照合并且 Close 幂等；pub/sub 断线重连语义按蓝本。
- go.work 只加了 use 一行；registry 模块本身零改动。
- 6379 集成真实跑过（本机 Redis 在）；hermetic 部分无 Redis 也可跑。
- 与 I1 合入后全树编译绿（主 agent 负责合入序验证）。
