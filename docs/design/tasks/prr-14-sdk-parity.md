# PRR-14 规格 — SDK 补齐

| 字段 | 值 |
| --- | --- |
| 状态 | 已验收（2026-12-29；留在工作树未提交） |
| 设计依据 | [协议发布前审查](../2026-12-26-protocol-release-review.md) §6 P2-11 全部五点、§4.3 P1-19 的去重键结论 |
| 依赖 | PRR-13（先落地并验收；串行链 12 → 13 → 14）。不改服务端、不改 proto |
| 文件面 | `sdks/go/**`、`sdks/ts/src/**`，及两套 SDK 的测试与 README 示例段 |

## 1. 目标与边界

两套 SDK 的能力对齐（P2-11 的五点），全部在 SDK 侧，不动服务端与 proto：

1. **TS 的 publish token 选项**：Go 有 `WithPublishToken`（发布时携带频道 token 供 ACL），TS 没有——补 `publish(…, { token })` 选项。
2. **Go 读 `connected.resumed`**：TS 读，Go 不读。补：connect 结果/回调事件携带 `resumed`（布尔）。
3. **TS 解析 `DISCONNECT_ERROR` 信封**：TS 目前只走 WebSocket（关闭帧携带断连码），不解析 `DISCONNECT_ERROR` 信封。补：分发面识别 `error` 信封中 `code=DISCONNECT_ERROR` + `metadata.disconnect_code` 的形态，统一为 `DisconnectError`（数值码 + 原因），与 WS 关闭帧路径同型。
4. **两套 SDK 可选的按位点去重**（P1-19 的结论：去重键是 `(stream_epoch, channel, offset)`，不是 `Message.id`）：默认关闭的选项，开启后对 `publication`（含攒批帧内逐条）按三元组去重，乱序或重投时只投一次；transient 消息无位点，不去重。
5. **Go 的 `Redirect` 消费补全**（P2-11 附带）：应用**手动**发起的重连不消费挂起的 `Redirect`——保持现状即可（自动重连路径已消费），只把「手动重连不等待 `retry_after`、不改拨地址」写进两套 SDK 的 README（P0-1 复核时的结论）。

## 2. 改动

### 2.1 TS（`sdks/ts/src/**`）

- `publish(channel, payload, opts)` 增加 `token?: string`：进 `Publish.token` 线格式字段（Go `WithPublishToken` 的对应面，grep 参照其实现）。
- 分发面：`error` 信封且 `code === "DISCONNECT_ERROR"` 时取 `metadata.disconnect_code`（JSON 数值）与 `message`，构造 `DisconnectError` 走既有断连处理路径（与 WS `CloseEvent` 路径汇合）；其余 `error` 信封行为不变。
- 去重选项：`MessageLoopOptions` 增加 `dedupeByPosition?: boolean`（默认 `false`）；开启时按 `(epoch, channel, offset)` 维护已见集合（每会话；内存有界——按频道保留最近 N=1024 个 offset 的环形或最大 offset 跳变判断，实现取简单者，注释写清语义）。
- `connected` 事件的 `resumed` 透出（TS 已有则确认）。

### 2.2 Go（`sdks/go/**`）

- connect 结果/事件补 `Resumed bool`（`Connected.resumed` 已在线格式上，SDK 丢弃——grep `Connected` 的处理点）。
- 去重选项：`WithDedupeByPosition()`（默认关闭），语义同上；实现挂在消息分发入口（`OnMessage` 之前），攒批帧逐条判定。
- README：手动重连与 `Redirect` 的关系一段（两套 SDK 都写）。

### 2.3 测试

- TS：token 进线格式；`DISCONNECT_ERROR` 信封 → `DisconnectError`（数值码对齐 WS 路径）；去重开关的开/关行为（重复 offset 只投一次；transient 不受影响）。
- Go：`Resumed` 透出（真/假两态）；去重开关同上。
- 两套 SDK 的 README 示例段同步（token、去重、`Redirect` 说明）。

## 3. 测试与验收

    (cd sdks/go && go build ./... && go vet ./... && go test -race ./...)
    (cd sdks/ts && npm run build && npx tsc --noEmit && npx jest)
    go build ./...
    golangci-lint run

jest 不退出属已知：读摘要行后按精确 PID kill。服务端面零改动——主 agent 验收抽查 `git diff` 无 `internal/`、`pkg/`、`proto/` 改动。

## 4. 非目标

- TS SDK 的非 WebSocket 传输接入（`DISCONNECT_ERROR` 解析只是前置）；去重的跨重连持久化（进程内即可）；`docs/**`（PRR-15）；服务端任何改动。
