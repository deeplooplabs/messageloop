# S1M-05 规格 — 协议先行（Redirect / PresenceBatch / cell_id / 断连码 3515・3516）

| 字段 | 值 |
| --- | --- |
| 状态 | 实施（2026-12-26 派发） |
| 设计依据 | [百万并发集群设计](../2026-12-26-million-connection-cluster.md) §3.7（协议与配置变更清单）、§3.6（Cell）、§3.4（presence 攒批） |
| 列车 | R2（本 PR 本身零行为变化，先行合入） |

## 1. 范围

纯协议与码表追加 + 生成物。**不新增任何服务端发送点**：Redirect 的发出在 S1M-15/19，`presence_batch` 在 S1M-22——本 PR 之后它们没有 emitter。

## 2. proto（`proto/messageloop/client/v2/service.proto`）

```
message Connect {
  // 1–7 既有字段不动
  string cell_id = 8;
}
message Connected {
  // 1–5 既有字段不动
  string cell_id = 6;
}
enum RedirectReason {
  REDIRECT_REASON_UNSPECIFIED = 0;
  REDIRECT_REASON_DRAIN = 1;
  REDIRECT_REASON_WRONG_CELL = 2;
  REDIRECT_REASON_SERVER_BUSY = 3;
}
message Redirect {
  string endpoint = 1;
  uint32 retry_after_ms = 2;
  RedirectReason reason = 3;
}
message PresenceBatch {
  repeated PresenceEvent events = 1;
}
// OutboundMessage oneof 追加（19 gap_notice 之后）：
//   Redirect redirect = 20;
//   PresenceBatch presence_batch = 21;
```

- 字段号审计：`OutboundMessage` 现占用到 19（`gap_notice`）；20/21 空闲（生成后复核无冲突）。`Connect` 现到 7（`caps`）、`Connected` 现到 5（`accepted_caps`）。
- 枚举值带 `REDIRECT_REASON_` 前缀，对齐既有 `RECOVER_STATE_*` 风格（buf lint 的 ENUM_VALUE_PREFIX）。
- 注释风格沿用该文件既有中文注释；每个新元素注明用途（设计 §3.3 排空、§3.6 Cell、§3.4 presence 攒批是三个使用方，均后续 PR 落地）。
- `mise run generate-protocol` 重新生成：root `protocol/genproto/**` 与 `sdks/ts/src/proto/**` 随动。

## 3. 断连码（同步四处）

| 处 | 改动 |
| --- | --- |
| `internal/wire/disconnect.go` | `DisconnectServerBusy{Code: 3515, Reason: "server busy"}`、`DisconnectServerDraining{Code: 3516, Reason: "server draining"}`；命名对齐 `DisconnectIdleTimeout` 风格；注释写明"可重连；收到前置 `Redirect` 时必须遵循其 `retry_after_ms`" |
| `internal/runtime/aliases_local.go` | 按既有 351x 别名模式补两个别名 |
| `sdks/go/disconnect.go`、`sdks/ts/src/client/disconnect.ts` | 码表 / 注释补 3515、3516；**不进 Terminal 列表**（仍只有 3503、3514） |
| `docs/protocol.md` Disconnect Codes 表 | 补两行：`3515 ServerBusy / Yes / Admission control rejected the connect; follow the Redirect retry_after_ms`；`3516 ServerDraining / Yes / Server draining for shutdown or wrong cell; follow retry_after_ms` |

## 4. 明确不做

- 不加 `caps` 协商（设计 §3.7：服务端直接发、客户端必须实现）。
- 不加任何服务端发送点或行为变化。
- 不动 `error_codes_test.go` 枚举的 `Error.code` 字符串码（那是错误码，不是断连码）。

## 5. 测试与验收

- `mise run generate-protocol` 成功且无 lint 违规（生成前置 `buf lint`）。
- `go build ./...` 绿；`go test ./internal/wire/...`（如有）绿；`error_codes_test.go` 不变且绿（root 包：`go test -run TestErrorCodes ./...` 或该文件所在包）。
- `sdks/ts` 构建绿（package.json 既有脚本；无则 `npx tsc --noEmit`）。
- 文档四处一致：wire、`protocol` 包注释、两个 SDK、`docs/protocol.md`。
- 生成物只含 proto 新元素带来的变化；`sdks/ts/dist/**` 不动。