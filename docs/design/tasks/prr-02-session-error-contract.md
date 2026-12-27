# PRR-02 规格 — 会话层错误契约收口

| 字段 | 值 |
| --- | --- |
| 状态 | 已验收（2026-12-27；留在工作树未提交） |
| 设计依据 | [协议发布前审查](../2026-12-26-protocol-release-review.md) §3 P0-4（第 1 项）、P0-7；§4.1 P1-10、P1-12、P1-11 的 D17 部分；§6 P2-9；§10 D4、D8、D16、D17、D19 |
| 依赖 | PRR-01（先落地；本 PR 不改 proto、不重新生成产物） |
| 文件面 | `internal/session/client.go`、`internal/runtime/recover.go`、`internal/serverapi/api_handler.go`，及三者的测试 |

## 1. 目标与边界

六件事：survey worker 的帧回显请求信封 ID；客户端协议与 Server API 的内部错误改为固定文案与状态码映射；错误信封的 `metadata` 带主体键；未知与空信封改软错误、connect 前的帧改 3501 并带错误帧；服务端不再采纳客户端传入的 session ID；`SurveyReply` 不再因 JSON payload 清掉 error。

不改 proto、不改线格式、不改两套 SDK、不动传输层。`Error.message` 自此不属于契约（声明本身进 PRR-15 的文档）；本 PR 落地后原文只进日志。

## 2. 改动

### 2.1 worker 帧回显请求信封 ID（D4 / P0-4 第 1 项）

- `runSurveyWorker`（`internal/session/client.go:1991`）已持有 `requestID`；调用点 `:1957` 所在的 `handleSurveyRequest` 持有入站信封 `in`。把 `in`（或其 ID）传入 worker。
- `sendSurveyTopError`（`:1976-1984`）加对应参数，改用 `MakeOutboundMessage(in, …)` 构造；三个调用点 `:1999`（计数失败）、`:2003`（超限复查）、`:2010`（执行失败）都回显。
- 成功的 `survey_result` 帧（`:2017-2019`）同样改 `MakeOutboundMessage(in, …)`。规则按 D5 定稿：响应请求的帧一律带请求 ID，成功帧不再是例外；`SurveyResult.request_id` 字段照旧填充，不动。
- SDK 无需改动：两套 SDK 都先按信封 ID 匹配（`sdks/go/client.go:2412-2433`、`sdks/ts/src/client/client.ts:765-780`），回显后主路径命中；Go 的「单 survey 在飞」兜底分支保留原样。

### 2.2 内部错误固定文案（D8 / P0-7）

客户端协议侧，五处带 `err.Error()` 上线的路径改为固定英文文案；原文只进日志（已有 `log.WarnContext` 的复用，没有的补一条）：

| 路径 | 位置 | 固定文案 |
| --- | --- | --- |
| 非断连错误兜底 `INTERNAL_ERROR` | `client.go:309-318` | `internal error`（该处目前不落日志，补 Warn） |
| 鉴权代理调用失败 `AUTH_ERROR` | `client.go:567-577` | `authentication failed`（日志已有，`:566`） |
| survey 计数失败 `INTERNAL_ERROR` | `client.go:1999` | `survey subscriber count failed`（日志已有） |
| survey 执行失败 `INTERNAL_ERROR` | `client.go:2010` | `survey execution failed`（日志已有） |
| 恢复失败 `RECOVER_FAILED`（recover_complete.error） | `internal/runtime/recover.go:611-615` | `history recovery failed`（确认 `res.Err` 是否有日志，无则补） |
| 订阅还原失败 `RECOVER_FAILED` | `client.go:1001-1009` | `failed to restore subscription`（`metadata.channel` 保留；确认 `failure.Err` 日志，无则补） |

Server API 侧，五个裸 `return nil, err` 映射为 gRPC 状态码，原文进日志（handler 目前不打日志，补 `log.WarnContext`）：

| 调用 | 位置 | 映射 |
| --- | --- | --- |
| `CountMatchingSubscribers` 失败 | `internal/serverapi/api_handler.go:159-161` | `codes.Internal`，`survey subscriber count failed` |
| `payloadBytes` 失败 | `:176-178` | `codes.InvalidArgument`，`invalid payload` |
| `Survey` 失败 | `:179-181` | `codes.Internal`，`survey execution failed` |
| `Presence` 失败 | `:401-403` | `codes.Internal`，`presence query failed` |
| `History` 失败 | `:475-478` | `codes.Internal`，`history read failed` |

已有的 `PermissionDenied`、`ResourceExhausted`、`FailedPrecondition`、参数校验映射不动。

### 2.3 错误信封的主体键（D16 / P1-10）

- 键集定为 `channel`、`request_id`、`disconnect_code`；键表登记进文档是 PRR-15 的事，本 PR 只补缺失的附着点。先例：订阅还原失败带 `channel`（`client.go:996-1007`）、`DISCONNECT_ERROR` 带 `disconnect_code`（`pkg/transport/framing/framing.go:180-182`）。
- 新增附着：订阅 ACL 拒绝（`client.go:1225-1231`，P1-10 的原始案例）；同类单频道拒绝一并带上保持一致——发布 ACL 拒绝（`:1520` 一带）、presence query 三处（`:2166`、`:2182`、`:2192`）、survey 的两处 ACL/namespace 拒绝（`:1906`、`:1919`，经 `sendSurveyError` 的顶层错误帧）。`internal/session/namespace.go` 的逐频道 `NAMESPACE_MISMATCH` 已按频道分帧，核对即可。
- 构造用 `structpb.NewStruct`，同 `:996-997` 的写法。

### 2.4 不再采纳客户端 session ID（D17 / P1-11）

- 删除采纳分支 `client.go:768-773`（`if !resumed && resumeAllowed && connect.SessionId != ""`）。此后 `c.session` 始终是服务端生成的 ID；客户端传入的 `session_id` 只用于 resume 匹配。
- 同节点 takeover 与跨节点 `AdoptIdentity` 的 resume 路径不动——那是恢复既有会话，不是自选新 ID。
- `:640-652` 匿名模式的忽略分支语义不变，注释改为覆盖新事实（一切未成功 resume 的传入 ID 都被忽略）。`:557-560` 一带「session ID is only adopted after authentication succeeds」的注释随采纳分支一起失效，照新事实改写；`originalSessionID` 送进鉴权代理请求的现状保持。
- 排查并更新断言采纳行为的既有测试（`p1_fixes_test.go` 的 P1-2 族是「不转发」方向，预期不受影响；grep connect 用例里的 `SessionId` 断言确认）。

### 2.5 未知/空信封与 connect 前的帧（D19 / P1-12）

- `client.go:364-367` 的 default 分支不再 `return DisconnectBadRequest`：改发一帧软错误（`BAD_REQUEST`、`client_error`、固定文案 `unknown or empty envelope`），连接保持。软错误的既有形态参考订阅校验（`:1161`、`:1183`）：发 `Error` 帧、不断连、正常返回。
- `client.go:325-328` 未认证且非 Connect 的帧：从 `DisconnectInvalidToken`（3500）改为先发一帧 `BAD_REQUEST`（`client_error`、`frame received before connect`）再 `return DisconnectBadRequest`（3501）。「先发错误帧、随后断连」的次序与 `:309-318` 兜底路径同形。
- 四个传输的入口都不需要改：错误帧经 `Send` 排队，断连走既有 `closeFromLoop`。

### 2.6 `SurveyReply` 不再清 error（P2-9）

- 删除 `client.go:2044-2046` 的 `if pub.Kind == PayloadKindJSON { err = nil }` 与其注释。此后 error 与 payload 并存时两者都转发（与今日 text/binary 分支一致），聚合端见 error 即记失败。两套 SDK 从不同时设置两者，无行为面。规则写进文档是 PRR-15 的事。

## 3. 测试与验收

新增或更新的测试（都在上述三个包内）：

- survey 异步失败帧与成功帧的信封 ID 等于请求 ID（三种失败 + 成功共四形态；现有 survey worker 测试改造）。
- 固定文案：错误帧的 `message` 不含内部错误原文；Server API 五个映射点的状态码。
- `metadata.channel`：订阅 ACL 拒绝等新增附着点。
- 未知信封成员、`{"id":…}` 空信封：收到 `BAD_REQUEST` 软错误且连接不断（复用 P1-12 的实测形态）。
- connect 前发 `ping`：先错误帧后 3501（原断言若是 3500 则更新）。
- 认证后 fresh connect 带任意 `session_id`：会话 ID 是服务端生成值，不等于传入值；resume 成功路径仍恢复原 ID。
- `SurveyReply` 同带 error 与 JSON payload：error 保留。

命令（Redis 在 127.0.0.1:6379，DB 不取新号）：

    MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/session/... ./internal/runtime/... ./internal/serverapi/... -count=1
    go build ./... && go vet ./...
    (cd sdks/go && go build ./...)
    golangci-lint run

主 agent 验收另跑 `-race` 三包与 `mise run lint`（持锁，不与实施子代理重叠）。

## 4. 非目标

- proto、产物、`docs/**`（D5 的信封 ID 规范、D16 的键表、`Error.message` 非契约的声明、P0-4 第 2/3 项、D18 的 resume 语义——全部 PRR-15）。
- 两套 SDK（回显后既有主路径命中；Go 兜底分支的清理是 PRR-14 的可选项）。
- 传输层与 `internal/proxy`（PRR-06 的面）。
