# PRR-07 规格 — 历史读取模型与 Server API 结果完整性

| 字段 | 值 |
| --- | --- |
| 状态 | 已验收（2026-12-27；留在工作树未提交） |
| 设计依据 | [协议发布前审查](../2026-12-26-protocol-release-review.md) §3 P0-8；§4.2 P1-8、P1-13 至 P1-16；§5 草案（`PublishResponse` / `GetHistoryResponse` / `GetPresenceResponse` / `SurveyResponse`）；§10 D9、D20、D14（`Publication.id` 退出 `GetHistory`）；§11 |
| 依赖 | PRR-06（先落地并验收；两者都改 proto 并重新生成，串行 06 → 07） |
| 文件面 | `proto/messageloop/server/v2/api.proto`、`internal/stream/broker.go` + `broker_memory.go` 及测试、`pkg/redisbroker/history.go` 及测试、`internal/serverapi/api_handler.go` + `scope.go`（清单登记）及测试、`internal/survey/survey.go`、`internal/runtime/{node,cluster_commands}.go`（survey asked 的管道）及测试，以及重新生成的产物 |

## 1. 目标与边界

Server API 的调用方从此能看到完整的结果：`Publish` 逐条逐目标的结果（含 position 与错误，P0-8）、`GetHistory` 的分页与 gap（P1-13）、`GetPresence` 的 occupancy 与 truncated（P1-14）、`Survey` 的询问数（P1-15）；`Disconnect.code` 做取值校验（P1-16）；定向会话投递补回 metadata（P1-8）；`Publication.id` 不再出现在 `GetHistory`（D14）。broker 层补"最近 N 条"读法与准确的分页元数据，为 PRR-11 的客户端 `rewind` 打底。

不引入按时间查询（那是 PRR-11 的 `Subscription.since_time`，客户端协议面）；不做往回翻页的游标（`latest` 取最近 N 条已覆盖示例与 IM 进房场景，见 §2.2 的契约）；不改 ACL 与能力位的行为（`presence.large_snapshot` 的现有闸门保持，只是把截断如实上报）。

## 2. proto 改动（`api.proto`）

与 §5 草案一致：

```protobuf
message PublishResponse {
  repeated PublicationResult results = 1;  // 与 PublishRequest.publications 一一对应（按序）
}
message PublicationResult {
  string id = 1;                     // 回显对应 Publication.id
  repeated TargetResult targets = 2; // 每个实际尝试的目标一条
}
message TargetResult {
  oneof target {
    string channel = 1;
    string session_id = 2;
  }
  messageloop.shared.v2.Position position = 3;  // 入历史时有 offset；定向投递无
  messageloop.shared.v2.Error error = 4;        // 失败原因；成功为空
}

message GetHistoryRequest {
  string channel = 1;
  messageloop.shared.v2.Position since = 2;
  int32 limit = 3;
  bool latest = 4;  // 最近 N 条：忽略 since，取留存中最新的 limit 条，升序返回
}
message GetHistoryResponse {
  repeated HistoryPublication publications = 1;
  messageloop.shared.v2.Position next_since = 2;  // 下一页的 since（仅 since 模式；见 §2.2）
  bool has_more = 3;
  bool gap = 4;
  messageloop.shared.v2.GapReason gap_reason = 5;
}

message GetPresenceResponse {
  map<string, PresenceInfo> clients = 1;
  int32 occupancy = 2;   // 频道总占用，含被截断者
  bool truncated = 3;    // clients 被策略上限截断
}

message SurveyResponse {
  string request_id = 1;
  repeated SurveyResult results = 2;
  int32 asked = 3;       // 实际收到 survey_request 的 session 数（本地 + 集群各节点实发之和）
}
```

`HistoryPublication` 删除 `id` 字段（`reserved` 该号）：`Publication.id` 只作为调用方的关联键回显在 `PublicationResult.id`，不再进入历史读取面。

## 2.2 分页契约（`latest` 与 `next_since` 的语义，实现与文档都以此为准）

- **since 模式**（`latest=false`）：自 `since.offset`（含）起升序取 `limit` 条。`next_since` = 最后一条返回消息的 offset + 1（同 epoch；空页时原样回传入参 `since`）。`has_more` = 留存中仍存在比本页更新的条目（比 `Truncated` 的 `len==limit` 启发式准确）。
- **latest 模式**（`latest=true`）：忽略 `since`，取留存中最新的 `limit` 条，升序返回。`has_more` = 留存中仍存在比本页最旧一条更旧的条目。`next_since` 不设置（留空）——往回持续翻页不是本 API 的诉求；调用方要继续向前（更新方向）分页时，从返回的最旧一条起用 since 模式。
- `gap` / `gap_reason` 两种模式都如实上报（留存头被裁、中段有洞）。
- 「读取方向」按此解释落地：`latest` 与 `since` 是两种读法，返回一律升序（D20/D24 在 Server API 侧的具体化）。

## 3. 服务端改动

### 3.1 broker 层（`internal/stream`、`pkg/redisbroker`）

- `HistoryPage` 增补 `NextSince uint64` 与 `HasMore bool`（语义按 §2.2；`Truncated` 保留原义，`FirstRetained` 已有）。
- `Broker` 接口新增 `HistoryLatest(ch string, limit int) (*HistoryPage, error)`：最新 `limit` 条，升序。两种 broker 都实现：memory 的环形缓冲直接取尾窗；Redis 的 zset 用 `ZRANGE -N -1`（`pkg/redisbroker/history.go` 现有 `History` 的升序扫描旁加）。
- `HasMore` 的计算不引入额外往返：memory 由 `head`/`count` 算；Redis 由返回窗与 `FirstRetained`（或首条 offset）比较得出。
- 接口改动波及的 broker 替身与测试同步。

### 3.2 Server API handler（`internal/serverapi/api_handler.go`）

- `Publish`（`:61-139` 一带）：逐条逐目标构造 `TargetResult`——频道目标带 position（入历史时）或错误（ACL 拒绝、频道越权、payload 编码失败、目标为空）；会话目标带错误（会话不存在、投递失败）或成功（无 position，见 P1-8 的形态说明）。全部目标失败不再是返回 `Internal` 的条件——结果在 `results` 里，RPC 本身只在请求本身非法时出错。定向投递的 `Message` 补回 `metadata`（P1-8；channel 与 position 维持现状：定向消息无频道位点，两种形态的差别交给 PRR-15 写文档）。
- `GetHistory`（`:447-497` 一带）：接入 `latest`、透出 `next_since`/`has_more`/`gap`/`gap_reason`；不再拷贝 `Publication.id`。
- `GetPresence`（`:421-434` 一带）：填 `occupancy` 与 `truncated`；`presence.large_snapshot` 的闸门逻辑不变。
- `Disconnect`（`:228-231` 一带）：`code` 校验——0（未指定）或 `3000` 或 `3500-3516`，否则 `InvalidArgument`（固定文案，原文不拼接）。
- `GetChannels` 失败的裸 `return nil, err` 一并映射为 `codes.Internal` 固定文案（PRR-02 复核时发现的漏网点，不在审查文档的原始清单里；D8 的意图覆盖它）。
- `Survey`：`asked` 由 `internal/runtime` 汇总——本地实发数 + 集群各节点实发数（`cluster_commands` 的 survey 命令与聚合面带回 per-node 计数）；节点失败时该节点计 0 并保持现状的空 `session_id` 结果行标注。`internal/survey/survey.go` 的聚合结构补 asked 通道。
- `internal/serverapi/scope.go`：新增的请求/响应字段按 census 清单登记（`rpcScopeRegistry`、`scopeFieldHandled`、`scopeFieldExempt`），`census_test` 必须绿。

### 3.3 重新生成

PRR-01 的生成纪律沿用：最多 2 次 `buf generate`，proto 全改完、`buf lint` 0 之后跑第一次。

## 4. 测试与验收

    flock -w 3600 /tmp/messageloop-campaign.lock env MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/stream/... ./pkg/redisbroker/... ./internal/serverapi/... ./internal/survey/... ./internal/runtime/... ./internal/session/... -count=1
    go build ./... && go vet ./...
    (cd protocol && go build ./... && go vet ./...)
    (cd sdks/go && go build ./...)
    (cd _examples/chatroom && go build ./...)
    (cd sdks/ts && npx tsc --noEmit)
    buf lint
    golangci-lint run

新增断言至少覆盖：`Publish` 部分失败逐目标可见（成功+失败混合、position 回填、id 回显）；`GetHistory` 两种模式（分页游标 +1、空页回传、gap 透出、`FirstRetained` 头裁）；`GetPresence` occupancy/truncated；`Survey` asked（本地 + 集群路径）；`Disconnect` 非法 code 拒绝；`HistoryPublication` 无 id；memory 与 Redis 两 broker 的 `HistoryLatest` 边界（0 条、不足 N、正好 N、超 N）。

主 agent 验收另跑 `-race` 三包与 `mise run lint`（持锁）。

## 5. 非目标

- 按时间的历史查询与客户端 `Subscription.rewind`/`since_time`（PRR-11）。
- 往回翻页游标（§2.2 已定边界）。
- `presence.large_snapshot` 闸门的行为变化、ACL 语义变化。
- `docs/**`（PRR-15；两种 Message 形态、分页契约的文档化）。
- 客户端协议的任何改动。
