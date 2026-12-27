# PRR-09 规格 — Presence 枚举、成员数据与 UPDATE

| 字段 | 值 |
| --- | --- |
| 状态 | 已验收（2026-12-28；留在工作树未提交；含验收补充——`GetPresence` 透出 `data`） |
| 设计依据 | [协议发布前审查](../2026-12-26-protocol-release-review.md) §4.1 P1-2、§4.4 P1-28、§6 P2-2（`PresenceInfo` 已随 PRR-08 下沉 shared）；§5 草案（`PresenceAction` enum、`PresenceInfo.data = 5`、`InboundMessage.presence_update = 14`、`PresenceUpdate`）；§10 D11、D25 |
| 依赖 | PRR-08（先落地并验收；`PresenceInfo` 已在 shared） |
| 文件面 | `service.proto`、`shared/v2/types.proto`（`PresenceInfo.data`）、`internal/occupancy/**`、`internal/runtime`（presence 事件与快照面）、`pkg/redisbroker`（presence 持久化）、`internal/session`（`presence_update` 分发与校验）、两套 SDK、`cmd/loadgen/presence.go`、`_examples/chatroom`（goclient、web），以及重新生成的产物 |

## 1. 目标与边界

Presence 从"进出的名单"变成"带状态的名单"（Ably、PubNub、Centrifugo 都有）：`action` 从自由字符串收紧为枚举（P1-2：发布后无法再收紧，string 上的拼写错误静默不匹配）；成员携带自定义 `data`（P1-28：IM 的输入中/在线状态等）；新增 `UPDATE` 动作与入站 `presence_update`，成员可更新自己的数据而不重进重出。

不改 presence 的订阅语义（精确频道、非 ephemeral、频道策略开关照旧）；不引入 per-key 的 TTL 或 CRDT 合并——`data` 是整体覆盖写；不做通配 presence（v1.0 设计已另行处理）。

## 2. proto 改动

对照 §5 草案：

```protobuf
// shared/v2/types.proto（PRR-08 已下沉）——PresenceInfo 加：
map<string, string> data = 5;  // 成员自定义状态；空 = 未设置

// service.proto：
enum PresenceAction {
  PRESENCE_ACTION_UNSPECIFIED = 0;
  PRESENCE_ACTION_JOIN = 1;
  PRESENCE_ACTION_LEAVE = 2;
  PRESENCE_ACTION_UPDATE = 3;  // 成员数据变化（同 session，新 data）
}
message PresenceEvent {
  string channel = 1;             // 始终是精确频道
  PresenceAction action = 2;      // 号不变，类型 string → enum
  PresenceInfo info = 3;
  uint64 gen = 4;                 // 含 UPDATE：每次成员状态变化都推进
}
message PresenceUpdate {          // 入站 InboundMessage.presence_update = 14
  string channel = 1;             // 精确频道；通配/ephemeral/未订阅 → BAD_REQUEST
  map<string, string> data = 2;   // 整体覆盖本会话的成员数据
}
```

JSON 线上：`action` 输出枚举名（`"JOIN"`/`"LEAVE"`/`"UPDATE"`，protojson 规则既有）；SDK 与示例里的 `"join"`/`"leave"` 小写字面量全部换枚举。

## 3. 服务端改动

- **occupancy 引擎（`internal/occupancy`）**：成员记录增加 `data`（`map[string]string`，拷贝入、拷贝出）；`UPDATE` 走与 join/leave 同一 `gen` 推进——快照自愈语义不变（gen 落后即重拉快照，数据变化也能被追平）。快照（`PresenceSnapshot.clients`）带 `data`。
- **入站分发（`internal/session`）**：`presence_update` 进 `dispatch_precheck_test` 的清单；校验与 `presence_query` 同族——精确频道（通配 `BAD_REQUEST`/`request_error`，P2-13 之前的既有行为）、频道在会话命名空间内（`NAMESPACE_MISMATCH`）、本会话确实在该频道上被 presence 跟踪（否则 `BAD_REQUEST`，`metadata.channel`）。合法路径调用 occupancy 的更新面，产生 `PresenceEvent{UPDATE}`。
- **集群与持久化（`pkg/redisbroker`、`internal/runtime`）**：presence 的 Redis 记录带 `data`（哈希字段或序列化块，按现有存储形态最小改）；`UPDATE` 事件进既有的 presence 事件通道（live bus），攒批器（`PresenceBatch`）对 UPDATE 与 join/leave 同批处理；跨节点的 occupancy 同步路径带 data。旧记录无 data 字段按空处理（不做双读，protobuf 自带缺省）。
- **Server API**：`GetPresence` 的 `clients` 随 shared `PresenceInfo` 自动带 `data`（无代码改动，确认即可）。
- **loadgen 与示例**：`cmd/loadgen/presence.go` 的动作字符串换枚举；`_examples/chatroom` 的 goclient 与 web 对 `action` 的比较换枚举名（web 的 TS 侧随 SDK）。

## 4. SDK 与示例

- **Go**：presence 事件/快照的类型面暴露 `PresenceAction` 枚举与 `Data`；新增 `UpdatePresence(channel, data)`（命名随 SDK 既有风格）——入站 `presence_update`，同步等待软错误（与 `Presence` 查询 API 同形）。
- **TS**：`converters.ts` 的 action 映射换枚举名；`client.ts` 新增 `updatePresence`；类型面 `Data` 透出。
- 两套 SDK 的测试同步（枚举名断言、UPDATE 往返、快照带 data）。

## 5. 重新生成

PRR-01 生成纪律沿用：最多 2 次 `buf generate`。

## 6. 测试与验收

    flock -w 3600 /tmp/messageloop-campaign.lock env MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/occupancy/... ./internal/runtime/... ./internal/session/... ./pkg/redisbroker/... ./internal/serverapi/... -count=1
    (cd sdks/go && go build ./... && go vet ./... && go test -race ./...)
    (cd sdks/ts && npm run build && npx jest)
    (cd cmd/loadgen && go build ./...)
    (cd _examples/chatroom && go build ./...)
    go build ./... && go vet ./...
    buf lint
    golangci-lint run

jest 不退出属已知：读摘要行后按精确 PID kill。

新增断言至少覆盖：枚举三值线上往返（JSON 枚举名）；`presence_update` 的四类拒绝（通配/越权/未跟踪/ephemeral）与 `metadata.channel`；UPDATE 事件带新 data 且 gen 推进；快照自愈在数据变化后仍成立（gen 落后重拉）；集群两节点的 UPDATE 可见；Redis 重启后 data 仍在；攒批含 UPDATE。

主 agent 验收另跑 `-race` 三包与 `mise run lint`（持锁）。

## 7. 非目标

- per-key TTL、部分字段合并（`data` 整体覆盖）、通配 presence、presence 的按 user 聚合。
- `docs/**`（PRR-15）。
- Server API 侧写 data 的入口（客户端 `presence_update` 已覆盖主场景；服务端代改留给后续需求）。
