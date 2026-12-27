# MIG-I1 第三方实现 Prompt（整段复制即可）

把下面「PROMPT」围栏里的全部内容发给实现 agent。不要摘要。做完后把完成报告交回主 agent 做严格验收。

规格：docs/design/2026-12-27-lynx-to-igniti-migration.md §2.1（已获用户批准；**待评审小点 A 已裁定：`EndpointOf` 无匹配 protocol 时不回退 `Instance.Addr`，返回 `ErrNoInstance`**）。

---

````
你是 igniti（Go 应用框架，lynx 的继任者）的实现工程师。项目根目录（工作目录）：

/home/qiulin/workspace/deeplooplabs/igniti

## 任务

独立实现 **MIG-I1：`contrib/registry` 扩展——endpoint 模型 + 客户端解析栈（Resolver/Watcher）+ Picker**。规格书（必须先通读再改代码）：

/home/qiulin/workspace/deeplooplabs/messageloop/docs/design/2026-12-27-lynx-to-igniti-migration.md §2.1

迁移背景（只读）：同目录 igniti/docs/MIGRATION.md、docs/COVERAGE.md（§8「registry 外部后端与客户端 resolver/picker 未实现」——本 PR 摘除后半句）。

## 蓝本（lynx v1.21.0 源码，只读对照）

~/go/pkg/mod/github.com/lynxland/lynx/contrib/registry@v1.21.0/
- registry.go（Endpoint/Instance/Filter/Status/MatchFilter/错误——模型扩展的蓝本）
- resolver.go 481 行（Resolver：watch 会话缓存 + stale max-age + 轮询兜底）
- watcher.go 343 行（watch 会话机制）
- picker.go 81 行（Random/RoundRobin/Rendezvous + KeyedPicker——一致哈希）
- errors.go / memory.go（错误哨兵与内存实现）
- 对应 _test.go（conformance_test.go 的测试形态照搬）

## 交付物（igniti 风格：显式优于隐式、构造期校验负数即错、中文 doc 注释对齐现有 registry.go）

1. **模型扩展**（改 `contrib/registry/registry.go` 等）：
   - `Endpoint{Protocol string, Addr string}`；`Instance` 增加 `Endpoints []Endpoint`；**`Addr` 保留为主端点**，`Validate` 放宽为「`Addr` 与 `Endpoints` 至少其一非空」（现有 Registrar/内存后端零行为改动——Addr 仍必填的场景由调用方语义保持）。
   - `Filter{Protocol string, IncludeUnhealthy bool}`、`Status`（含 JSON Marshal/Unmarshal 与 String，蓝本同形）、`StatusPassing`、`ProtocolGRPC`/`ProtocolHTTP` 常量、`MatchFilter(f, inst)`、`EndpointOf(inst, protocol)`。
   - **裁定 A（必须遵守）**：`EndpointOf` 在 `Endpoints` 无匹配 protocol 时**不回退** `Instance.Addr`——返回 `ErrNoInstance`。
   - 错误哨兵：`ErrBadName`、`ErrNotRegistered`、`ErrNoInstance`、`ErrResolverClosed`（语义按 lynx 蓝本）。
2. **Resolver**（新文件，如 `resolver.go`/`watcher.go`）：`NewResolver(d Discovery, opts...) *Resolver`；`Get(ctx, name, filter)`、`GetAll(ctx, name, filter)`、`Subscribe`、`Close`；选项 `WithPicker`、`WithStaleMaxAge`、`WithPollInterval`、`WithResolverLogger`、`WithResolverClock(clock.Clock)`——lynx 的 `lynx.Clock` 换 `github.com/deeplooplabs/igniti/contrib/clock`（`contrib/registry/go.mod` 增加 clock 依赖，版本经根 go.work 本地解析）。缓存/watch/stale/轮询语义按蓝本 port；不要服务定位器、不要接口断言收集。
3. **Picker**（新文件 `picker.go`）：`Picker.Pick(instances) (Instance, error)`、`KeyedPicker.Pick(key, instances)`、`RandomPicker()`、`RoundRobinPicker()`、`RendezvousPicker()`（HRW 一致哈希——蓝本逐行对照）。
4. **内存后端**：`memory.go` 按新模型补通（Instance 带 Endpoints 的注册/发现/watch 快照），供测试与 Demo 使用。
5. **测试**：port 蓝本 conformance/resolver/watcher/picker 测试并适配 igniti 契约；新增 EndpointOf 不回退裁定 A 的用例；`go test ./... -race` 全绿（在 contrib/registry 模块内）。
6. **文档**：`docs/COVERAGE.md` §8 registry 行更新（resolver/picker/endpoint 模型已实现；Consul/DNS 后端仍未）；`docs/DESIGN.md` registry 相关章节补 endpoint 模型与解析栈一段。

## 硬性约束

- 只改 `contrib/registry/*`（含 go.mod 加 clock 依赖）与 `docs/{COVERAGE,DESIGN}.md`；**不动** `contrib/registry-redis`（另一 agent 并行在做——即使它尚未存在也不创建）、不动核心模块、不动 go.work（clock 已在）。
- 现有公共 API（`Backend`/`Discovery`/`Watcher`/`Registrar` 及其选项）零破坏；内存后端与 Registrar 的既有测试全量保持绿。
- `WithResolverClock` 等选项负数/非法值构造期报错（对齐现有 `WithHeartbeatInterval` 形态）。
- 不要 `git commit` / `git push`；改动留在工作树。
- gofmt 你改动的文件；`golangci-lint run` 0 issues（contrib/registry 目录）。
- 测试命令（在该模块目录）：`go test ./... -race -count=1`；根 `go build ./...` 确认 go.work 全树编译。

## 完成报告（必须交回，中文）

1. 改动文件清单（含新增）
2. 公开 API 终稿清单（符号级：类型/函数/选项/错误哨兵——供 PR-I2 与 messageloop M2 对接，一字不差）
3. 测试命令与输出尾行（原文粘贴，含 -race）
4. 与规格/蓝本的任何偏差及理由（尤其：Validate 放宽的精确措辞、Resolver 缓存与 stale 语义、Rendezvous 哈希选择、clock 依赖版本解析方式）
````

---

主 agent 验收提示（不随 PR 派发）：

- 裁定 A 钉死：EndpointOf 无匹配 → ErrNoInstance，不回退 Addr（用例断言）。
- Registrar/内存后端零行为改动（既有测试原样绿）；Validate 放宽不放过空 Instance。
- Resolver 语义抽查：watch 快照合并、stale max-age 过期回退轮询、Close 幂等。
- go.work 全树编译 + registry 模块 -race 绿；COVERAGE/DESIGN 同步。
- API 终稿与 PR-I2/M2 的对接面一致（symbol-for-symbol）。
