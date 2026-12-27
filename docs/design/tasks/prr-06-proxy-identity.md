# PRR-06 规格 — 代理钩子显式身份、独立方法名、HTTP 方法判别与鉴权请求头

| 字段 | 值 |
| --- | --- |
| 状态 | 已验收（2026-12-27；留在工作树未提交） |
| 设计依据 | [协议发布前审查](../2026-12-26-protocol-release-review.md) §3 P0-5、P0-6；§6 P2-10（headers 与 query 部分）、P2-12（proxyserver 注释）；§10 D6（B+C）、D7（A） |
| 依赖 | PRR-02（先落地；本 PR 在它的 `client.go` 基础上改）。与 PRR-07 串行（06 → 07，见 §11.3：两者都要重新生成产物） |
| 文件面 | `proxy.proto`、`internal/proxy/**`（`proxy.go`、`service.go`、`http.go` 及测试）、`internal/session/{client,session,transport}.go`、`pkg/transport/ws/`（握手处捕获 headers 与 query）、`protocol/proxyserver/{handler,server,mux}.go` 及测试、`sdks/go/example/proxyserver/main.go`、`_examples/chatroom/cmd/backend/main.go`、十三个含 Proxy 替身的测试文件（`internal/serverapi/auth_test.go`、`internal/proxy/{auth_cache,http,router,transport}_test.go`、`internal/runtime/{node,rpc_timeout,session_takeover_concurrency,client_fix,cluster_redis_integration}_test.go`、`internal/session/{admission,p1_fixes}_test.go`、`protocol/proxyserver/server_test.go`，以 grep 重锚为准），以及重新生成的产物 |

## 1. 目标与边界

四件事：四个生命周期钩子的请求改为显式身份字段（`username` 的语义不一致是发布阻断）；钩子在代理路由里获得独立的 `$on_*` 方法名（宽路由不再把钩子与 RPC 混在一起）；HTTP 代理按方法加路径后缀（单 endpoint 后端可判别九种调用）；`AuthenticateRequest` 带上 HTTP headers 与 query（Cookie / 查询串鉴权可接入）。

不改鉴权缓存（键仍为 `sha256(token)`，不随 headers 与 query 变化——缓存的判定按 token 复用，这是有意为之）；不改钩子的接收方拓扑（`OnConnected` 仍发鉴权所用代理、其余按频道路由）；不改钩子的触发时机（不对称的事实留给 PRR-15 写文档）；不动两套 SDK 的客户端面（SDK 不实现钩子；`sdks/go/example/proxyserver` 是示例后端，随参考实现一起改）。

## 2. proto 改动（`proxy.proto`）

与审查文档 §5 的草案一致：身份做成一个嵌套的 `SessionIdentity` 块，四个钩子复用；旧字段号不保留（删除即删除，无需 reserved——没有已发布基线）。

```protobuf
message SessionIdentity {
  string session_id = 1;
  string user_id = 2;
  string client_id = 3;    // Connect.client_id（设备/端）
  string client_type = 4;  // Connect.client_type
  string namespace = 5;    // 会话命名空间
}

message OnConnectedRequest {
  SessionIdentity identity = 1;
}
message OnSubscribedRequest {
  SessionIdentity identity = 1;
  string channel = 2;
}
message OnUnsubscribedRequest {
  SessionIdentity identity = 1;
  string channel = 2;
}
message OnDisconnectedRequest {
  SessionIdentity identity = 1;
  uint32 code = 2;    // 关闭该连接的断连码（Disconnect.Code）
  string reason = 3;  // 断连原因文本
}

message AuthenticateRequest {
  string client_id = 1;
  string token = 2;
  string client_type = 3;
  string session_id = 4;
  string remote_addr = 5;
  map<string, string> headers = 6;  // HTTP 请求头（键为规范形式，重复头取首值）；非 HTTP 传输为空
  string query = 7;                 // 原始查询串（不含 '?'）；非 HTTP 传输为空
}
```

注意：`username` 字段（含其语义不一致的取值）随旧形状一起消失；`user_id` 只填鉴权得出的 user ID（`OnConnected` 原实现错填 `connect.client_id`，见 §3.2）。

## 3. 服务端改动

### 3.1 Go 侧类型与转换（`internal/proxy/proxy.go`）

新增 `SessionIdentity` 结构（五字段对应 proto）；四个钩子的 ProxyRequest 类型改为持有 `Identity SessionIdentity`（`OnDisconnectedProxyRequest` 另加 `Code uint32`、`Reason string`），删除 `Username` 字段；`AuthenticateProxyRequest` 加 `Headers map[string]string`、`Query string`。`ToProtoRequest`/`FromProto…` 全部同步。

### 3.2 钩子调用点（`internal/session`）

- `OnConnected`（`client.go` 一带，原 `:848-854`）：`Identity.UserID` 填鉴权得出的 user ID（修复错填 `connect.ClientId` 的语义——这正是 P0-5 的表格），`ClientID` 填 `connect.ClientId`，`ClientType` 填 `connect.ClientType`，`Namespace` 填会话已绑定的命名空间。接收方不变（鉴权所用代理）。
- `OnSubscribed` / `OnUnsubscribed`（原 `:1691-1697`、`:1778-1785`）：路由方法从 `"subscribe"` / `"unsubscribe"` 改为 `"$on_subscribed"` / `"$on_unsubscribed"`；身份块照上。SubscribeAcl / PublishAcl 的路由方法（`"subscribe"` / `"publish"`）**不变**。
- `OnDisconnected`（`session.go` 原 `:727-737`）：路由方法从 `"disconnect"` 改为 `"$on_disconnected"`；`Code` 与 `Reason` 取正在关闭该会话的 `Disconnect`；身份块照上（未认证连接的 user/client 为空串，如实）。
- 方法名常量与 `SystemMethodAuthenticate = "$authenticate"` 放一处（`client.go:372` 一带或独立常量块），`$` 前缀语义一致：系统内部方法，不与 RPC 方法名冲突。

### 3.3 鉴权请求的 headers 与 query

- `internal/session/transport.go` 新增可选接口（不并入 `Transport`，测试替身零改动）：

  ```go
  // RequestMetadata is implemented by transports that carry an HTTP
  // handshake. Headers keys are canonical; repeated headers take the first
  // value. Query is the raw query string without the leading '?'.
  type RequestMetadata interface {
      RequestHeaders() map[string]string
      RequestQuery() string
  }
  ```

- connect 路径构造 `AuthenticateProxyRequest` 时对 `Transport` 做类型断言取值；gRPC / QUIC / KCP 不实现该接口，字段为空。
- `pkg/transport/ws/` 的握手处在升级请求（`ServeHTTP` 的 `r *http.Request`）上捕获 `r.Header`（规范键、重复取首值）与 `r.URL.RawQuery`，存进 WS 传输适配器并实现该接口。
- 鉴权缓存（`internal/proxy/auth_cache.go`）零改动：键仍是 `sha256(token)`。

### 3.4 HTTP 代理的方法判别（`internal/proxy/http.go`）

九个 POST（`:162`、`:199`、`:235`、`:267`、`:299`、`:330`、`:361`、`:392`、`:423` 一带）从 `p.endpoint` 改为 `p.endpoint + "/" + 方法名`：`authenticate`、`subscribe_acl`、`publish_acl`、`on_connected`、`on_subscribed`、`on_unsubscribed`、`on_disconnected`、`rpc`、`authenticate_api_key`。末尾带 `/` 的 endpoint 配置做拼接归一。方法名进调试日志的现状保留。

### 3.5 参考后端与示例

- `protocol/proxyserver`：handler/server 按 proto 新形状传递；`handler.go:9-11`、`mux.go:24-27` 的注释按「服务端路由器最具体者胜」更正（P2-12）；e2e 与单元测试同步（含 headers/query 的透传断言、路径后缀的路由断言）。
- `sdks/go/example/proxyserver/main.go`、`_examples/chatroom/cmd/backend/main.go`：实现新形状。
- 13 个含 Proxy 替身的测试文件：`Username` 字段改名与新增字段的编译面修复；断言语义按新行为更新（钩子方法名、OnConnected 的 user_id）。

## 4. 重新生成

PRR-01 的生成纪律沿用：整个任务最多 2 次 `buf generate`，proto 全部改完、`buf lint` 为 0 后跑第一次；不带 `--path`、不带 `--clean`。

## 5. 测试与验收

    flock -w 3600 /tmp/messageloop-campaign.lock -- env MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/proxy/... ./internal/session/... ./internal/runtime/... ./internal/serverapi/... ./pkg/transport/... -count=1
    (cd protocol && go build ./... && go vet ./...)
    (cd protocol/proxyserver && go test -race ./...)
    (cd sdks/go && go build ./... && go vet ./...)
    (cd _examples/chatroom && go build ./...)
    (cd sdks/ts && npx tsc --noEmit)
    go build ./... && go vet ./...
    golangci-lint run
    buf lint

新增断言至少覆盖：四个钩子请求的完整身份字段（含 OnConnected 的 user_id 不再是 client_id）；`$on_*` 方法名路由（`method: "subscribe"` 的路由不再收 OnSubscribed，`"*"` 仍收）；OnDisconnected 的断连码与原因；HTTP 路径后缀九种；WS 握手的 headers/query 进 AuthenticateRequest（重复头取首值）；gRPC/QUIC/KCP 下两字段为空。

主 agent 验收另跑 `-race` 三包与 `mise run lint`（持锁）。

## 6. 非目标

- 钩子触发时机的对称性（connect 初始订阅、跨节点恢复不触发 OnSubscribed；SubRefresh 吊销不触发 OnUnsubscribed；OnConnected 仅带 token 时发；OnDisconnected 无条件发且同步阻塞关闭——现状如实，PRR-15 写文档）。
- 鉴权缓存的键、TTL 与 single-flight（零改动）。
- 连接期间的重新鉴权（P2-10 的另一半，§11.4 明确不在范围）。
- `UserInfo` 死字段清理（PRR-08）、`docs/**`（PRR-15）。
- gRPC metadata → headers 的映射（不引入）。
