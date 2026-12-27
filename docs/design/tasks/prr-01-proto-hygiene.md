# PRR-01 规格 — proto 注释与码表卫生

| 字段 | 值 |
| --- | --- |
| 状态 | 已验收（2026-12-27；留在工作树未提交） |
| 设计依据 | [协议发布前审查](../2026-12-26-protocol-release-review.md) §6 P2-4（proto 注释语言与内部代号）、P2-5（`buf breaking` 档位）、P2-7（断连码表注释）；§4.3 P1-24（错误码表漂移）；§10 D14（`PublishAck.id` 注释）；§6 P2-12（SDK 文档的码范围）；§7 DOC-10；§11.2 |
| 依赖 | 无。本 PR 单独落地：它重新生成全部 proto 产物，期间不能有别的 PR 在构建 |
| 文件面 | 五个 `.proto`（仅注释）、`error_codes_test.go`、`internal/wire/disconnect.go`（仅注释）、`pkg/transport/framing/framing.go`（仅注释）、`buf.yaml`、`sdks/go/README.md`、`sdks/go/MIGRATION_GUIDE.md`、`docs/protocol.md`（错误码表两行），以及重新生成的产物 |

## 1. 目标与边界

本 PR **不改任何线格式、字段号、类型或行为**。改完之后 `buf generate` 的产物相对改之前只有注释行不同。它是后续所有 PR 的起点：先把生成产物的基线刷新一次，之后的 PR 再动线格式。

不要求向后兼容，所以不做任何保留、别名或过渡。

## 2. 改动

### 2.1 proto 注释

五个文件里只有 `proto/messageloop/shared/v2/errors.proto` 是纯英文，其余四个都有中文注释（`service.proto` 47 行、`proxy.proto` 14 行、`types.proto` 12 行、`api.proto` 1 行）。全部改成英文，并且：

- 去掉内部代号：`KD-*`、`PR-*`、`PR-KA-*`、`S1M-*`、`B3`、“设计 §x.y”之类。这些会原样进入生成的 godoc 与 JSDoc。
- 去掉过期的进度说明，把事实留下。例如 `Redirect` 的注释（`service.proto:151-153`）写着“本 PR 不加发送点（S1M-15/19 落地）”，发送点其实早已合入：改成陈述句，说明它由排空、跨 Cell 路由、准入拒绝三处发出，帧序固定为先 `Redirect` 后断连。`PresenceBatch` 的注释（`:270-272`）同理。
- `PublishAck.id` 的注释（`service.proto:172`）写的是“消息 ID”，实际是请求信封 ID 的回显。改成：回显请求的信封 ID，用于关联；它不是消息 ID，消息 ID 是 `<channel>-<offset>`（见 `Message.id`）。只改注释，字段与行为不动。
- 语义必须与代码一致。翻译时对照实现，发现注释本身说错了就改正并在完成报告里列出。以下几处已知需要保留原意：`Connected.subscriptions` 的“必须带回 ephemeral”（行为由 PRR-08 修正，注释不动）；`PresenceEvent.action` 仍是 `"join" | "leave"`（PRR-09 改枚举）。
- 包级注释与死指令。openapiv2 插件只读贴在 `package` 语句上的那一个注释块：按空行切段，第一段作 `info.title`（以句号结尾就不作标题，退回文件路径），其余段作 `info.description`。现状：`proxy.proto:3`、`api.proto:3`、`errors.proto:3` 三处 `// buf:lint:ignore PACKAGE_DIRECTORY_MATCH` 压在 `package` 语句上，所以 `proxy`、`api`、`errors` 三个 swagger 的标题是这条指令的文本；`service.proto` 与 `types.proto` 没有包注释，标题是文件路径。处置：
  - 删除四条已经不起作用的指令：上述三条 `PACKAGE_DIRECTORY_MATCH`，以及 `api.proto:9` 的 `// buf:lint:ignore FILE_SAME_GO_PACKAGE`。已在未改动的副本上实测，删掉后 `buf lint` 仍为 0（目录 `proto/messageloop/<name>/v2` 本就匹配包名；`messageloop.server.v2` 包只有这一个文件）。
  - `service.proto:12-13` 的 `RPC_REQUEST_STANDARD_NAME` / `RPC_RESPONSE_STANDARD_NAME` 两条指令保留：删掉会触发两条违规（实测）；它们贴在 `rpc` 上，不进标题。
  - 五个文件各写一段包级注释：第一段是一行英文标题，不以句号结尾；需要说明的内容放第二段。

### 2.2 错误码表

- `errors.proto` 的注释码表（`:11-35`，现有 19 个码）补上 `NAMESPACE_REQUIRED`（`auth_error`：连接时没有解析出命名空间）与 `NAMESPACE_MISMATCH`（`acl_error`：频道在会话命名空间之外）。
- `RATE_LIMITED` 的说明改为：发布限速（`internal/session/client.go:1479`）、同一会话已有 survey 在飞（`:1923`）、survey 限速（`:1927`）三处都会发出。
- `POLICY_DENIED` 的说明改为：只在 presence 查询被频道策略关闭时发出（`internal/session/client.go:2180`）。
- `error_codes_test.go` 的生产码清单（`:20-47`）补上这两个码。发出点在 `internal/session/namespace.go:41`（`NAMESPACE_MISMATCH`）与 `:54`（`NAMESPACE_REQUIRED`）。
- 码表测试 `TestWellKnownErrorCodeTable` 有两个性质，改注释时必须知道。其一，它不扫描源码，只核对 `productionErrorCodes` 与注释表互相覆盖，所以漏掉的码它自己发现不了。其二，它把 `message Error {` 到 `string code = 1;` 之间所有 `[A-Z][A-Z0-9_]{3,}` 形态的记号都当作码：注释里除这 21 个码之外，不能出现任何四个字母以上的全大写词，`JSON`、`HTTP`、`UUID` 都会被计为码而失败。
- `docs/protocol.md` 的错误码表（`:551-575`，自称与 `errors.proto` 的注释保持同步）同步这两行描述（`:562` `POLICY_DENIED`、`:564` `RATE_LIMITED`）。`NAMESPACE_*` 两行文档里已有（`:557-558`）。

### 2.3 断连码表注释（`internal/wire/disconnect.go`）

- 3502（`:49-50`）：现注释是 Centrifugo 的“认证超时”语义。实际只用于会话所有权已易主：跨节点接管命令围栏旧连接（`internal/runtime/cluster_commands.go:390`）、自审发现本地附着已过期而围栏（`internal/runtime/cluster_repair.go:546`）、resume 认领失败时拒绝这次连接（`internal/runtime/cluster_resume.go:169`）。照此改写。
- 3503（`:55-56`）：改为“保留给 Server API `Disconnect` 显式指定的禁止重连；服务端没有内部触发点（排空路径明确不用它，见 `internal/runtime/node.go:459` 的注释），停机排空用 3516”。
- 3506 至 3509（`:73-98`）：四个常量在服务端没有任何触发点，只在 `internal/session/runtime.go:57-60` 与 `internal/runtime/aliases_local.go:32-35` 保留别名。注释里“can be issued when …”的假设句改为“保留定义，本服务端无触发点”。
- 3516（`:132-135`）：确认注释写明两种来源：停机排空，以及会话属于其他 Cell（`WRONG_CELL`）。现有注释已包含，核对即可。
- `pkg/transport/framing/framing.go:174-175` 的注释写着断连码范围是 3500 至 3514，改为 3500 至 3516。

### 2.4 `buf breaking`

`buf.yaml` 的 `breaking.use` 从 `FILE` 提到 `WIRE_JSON`（覆盖 protobuf 二进制与 JSON 两种线上形式）。首个对外 tag 时尚不存在，本 PR 不建基线；命令留待发布时执行：`buf breaking --against '<首个对外 tag 的 git ref>'`。

### 2.5 SDK 文档

`sdks/go/README.md:110` 与 `sdks/go/MIGRATION_GUIDE.md:94` 把断连码范围写成 3500 至 3513，改为 3500 至 3516。

## 3. 重新生成

`buf generate`（根目录；产出 `protocol/genproto/**` 与 `sdks/ts/src/proto/**`）。预检已在未改动的 proto 上跑过：2 秒完成，零差异，说明已提交的产物是同步的。本 PR 改完注释后再跑一次，产物里只应有注释与描述文字的变化。

生成纪律：

- `buf.gen.yaml` 用的是五个远程插件，本机未登录 Buf 注册中心，匿名调用限 **10 次每小时**，整个战役共用。本 PR 全程最多 2 次 `buf generate`：proto 全部改完、自查通过后跑一次；之后若又改了 proto，才跑第二次。不循环生成；遇到 429 按 `Retry-After` 等待。
- 必须完整生成：不带 `--path`，不带 `--clean`（它会先删掉输出目录）。CI 会校验产物无漂移。
- 不要改用本地插件：本机闲置的 protoc-gen-go 是 1.36.11，与固定的 1.36.10 版本头不同，CI 的漂移校验会失败。

## 4. 测试与验收

- `buf lint` 0；`buf generate` 后 `git diff --stat -- protocol/genproto sdks/ts/src/proto` 里产物文件的变化只有注释与描述（抽查 `service.pb.go`、`service_pb.ts`、`api.swagger.json` 的 diff）；五个 `*.swagger.json` 的 `info.title` 都是有意义的英文标题（既不是指令文本，也不是文件路径），且不含 `buf:lint:ignore`。
- `go build ./...`（根模块）、`cd protocol && go build ./... && go vet ./...`、`cd sdks/go && go build ./... && go vet ./...`、`cd sdks/ts && npx tsc --noEmit`。
- `go test . -run TestWellKnownErrorCodeTable -count=1 -v` 与 `go test ./internal/wire/... ./pkg/transport/framing/... -count=1`。注意 `-run TestErrorCodes` 匹配不到任何测试、会静默通过，不要用。
- `golangci-lint run` 0。
- 五个 `.proto` 里不再有中文注释与内部代号：`grep -rnP '//.*[\x{4e00}-\x{9fff}]' --include='*.proto' proto` 为空；`grep -rnE 'KD-|PR-KA|PR-[0-9]|S1M-|本 PR' --include='*.proto' proto` 为空。
- CI 的校验只有一条与生成有关：重新生成后 `git diff --exit-code` 必须为空。CI 不跑 `buf lint`，它是本 PR 的本地门禁。

## 5. 非目标

- 任何字段、枚举值、字段号的增删（PRR-08 起）。
- `docs/protocol.md` 的其余勘误（PRR-15）。
- Go 与 TS SDK 源码（本 PR 只动 SDK 文档里的两行）。
