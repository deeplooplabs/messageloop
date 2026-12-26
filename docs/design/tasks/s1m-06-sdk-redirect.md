# S1M-06 规格 — SDK：Redirect 处理、retry_after、allowRedirect、cell_id 回带

| 字段 | 值 |
| --- | --- |
| 状态 | 实施（2026-12-26 派发） |
| 设计依据 | [百万并发集群设计](../2026-12-26-million-connection-cluster.md) §3.3「SDK」、§3.6「路由」 |
| 依赖 | S1M-01（全抖动，已合入工作树）、S1M-05（协议臂与码表，已合入工作树） |
| 列车 | R2（SDK 侧先行，与服务端发送点 15/19 解耦） |

## 1. 范围

两个 SDK（Go、TS）的客户端行为，全部围绕 S1M-05 已落地的协议元素：

a) `OutboundMessage.redirect` 的接收与记录；
b) 重连延迟遵循 `retry_after_ms`；
c) `allowRedirect` 选项与 `endpoint` 跟随（同 scheme）；
d) 重连的 `Connect.cell_id` 回带。

服务端零改动；协议零改动；**本 PR 之后 SDK 能处理 Redirect，但服务端还没有任何发送点**（15/19 落地才有）——所以本 PR 同时要保证没有 Redirect 时行为与现状完全一致。

## 2. 行为规格

### a) Redirect 接收

读循环收到 `Redirect` 信封：记录 `(endpoint, retry_after_ms, reason)` 到会话/客户端的可重连状态里，**不视为错误、不改变连接状态**——服务端随后会以 3515/3516 断连（§3.7 的发送次序：Redirect 先、带码 Error 后），SDK 按既有断连流程走重连。Redirect 到达但后续没有断连（异常时序）：记录仍保留至下一次重连使用后清除。

### b) retry_after 遵循

```
reconnect delay = max(jitteredDelay(...), retry_after_ms)   // 有最近一次 Redirect 时
                = jitteredDelay(...)                          // 无 Redirect 时（与 S1M-01 现状一致）
```

- `retry_after_ms` 只来自**最近一次** Redirect；使用一次后清除（连接成功即清除全部记录）。
- 上限：合成的延迟不再封顶于 `ReconnectMaxDelay`——`retry_after_ms` 是服务端指令，优先于客户端封顶；文档（S1M-20 会落部署文档）说明这一点。

### c) allowRedirect（默认 true）与 endpoint 跟随

- `true` 且 `endpoint` 非空且 scheme 与当前连接相同（ws↔ws、wss↔wss、grpc↔grpc…）：**本次重连**拨 `endpoint`，连接成功后**恢复原始地址**（下次重连回到原 endpoint——不永久替换）。
- `false`：不跟随 `endpoint`（`retry_after` 仍遵循）。
- scheme 不同：不跟随（同 false 处理）。
- 新增选项 `AllowRedirect`（Go）/ `allowRedirect`（TS），默认 `true`。

### d) cell_id 回带

- Session 记录 `Connected.cell_id`（服务端在 Connected 帧里告知的归属 Cell）。
- 重连的 `Connect` 消息带 `cell_id = 记录值`；全新会话不带（空字符串 / 省略）。
- **只回带，不解释**：SDK 不做任何本地 Cell 判断（WRONG_CELL 的服务端路由在 S1M-19）。

## 3. 改动清单

| 文件 | 改动 |
| --- | --- |
| `sdks/go/client.go` | Redirect 信封处理、重连延迟合成（`max(jitter, retry_after)`）、拨号地址选择、`Connect.cell_id` 回带 |
| `sdks/go/options.go` | `AllowRedirect bool`（默认 true） |
| `sdks/ts/src/client/client.ts`、`sdks/ts/src/client/options.ts` | 同构 |
| 两 SDK 测试 | §4 的用例 |

## 4. 测试与验收

- Redirect 帧解析与记录（构造帧 → 断言记录；异常时序：Redirect 无后续断连时记录保留）。
- `max(jitteredDelay, retry_after)` 合成（retry_after 大于抖动值时取 retry_after；小于时取抖动值；无 Redirect 时纯抖动）。
- `allowRedirect=true` + 同 scheme endpoint：本次拨 endpoint、成功后恢复原地址；`allowRedirect=false`：不跟 endpoint；scheme 不同：不跟。
- `cell_id` 回带：有 `Connected.cell_id` 时 Connect 带上；无则不带。
- 3515 / 3516 → 非终态、触发重连（既有 Terminal 语义 + 05 的码表，行为断言）。
- 无 Redirect 的全部既有重连用例**不改动且全绿**（行为不变门禁）。
- 命令：`cd sdks/go && go test ./...`；`cd sdks/ts && npm test`。
- 服务端与协议零改动（`git status` 不出现 `sdks/` 与 `docs/protocol.md` 之外的实现改动）。

## 5. 非目标

- 不做服务端 Redirect 发送点（S1M-15/19）；不做 Cell 路由判断；不做 `presence_batch` 解析（S1M-22）；不做 `PresenceBatch` 相关任何事；不处理 `RedirectReason` 的分支语义（记录即可，SDK 不因 reason 改变行为）。