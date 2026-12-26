# S1M-03 规格 — 用户索引 MGET、lastApplied 会话级化、proxy 连接池、auth_timeout

| 字段 | 值 |
| --- | --- |
| 状态 | 实施（2026-12-26 派发） |
| 设计依据 | [百万并发集群设计](../2026-12-26-million-connection-cluster.md) §3.4「其他」、§3.3「鉴权路径」、§2.1 #5/#16/#18 |
| 列车 | R1 速赢 |

## 1. 问题

四项独立速赢：

- a) 按 user 的操作对每个会话单独 `GET` 租约——N+1 往返（§2.1 #18）。
- b) occupancy 去重表 `lastApplied`（`internal/runtime/node.go:64-66`）节点级、永不清理——内存随（频道 × 会话）增长（§2.1 #16）。
- c) HTTP 代理用默认连接池（`MaxIdleConnsPerHost=2`）——鉴权/RPC 高速率下 TCP+TLS churn（§2.1 #5）。
- d) 鉴权与 RPC 共用 30 s 超时——重连风暴下每个挂起连接占 30 s（§2.1 #5）。

## 2. a) MGET 批量展开

- 现状：`internal/runtime/cluster_user_index.go:32-43`——`ListUserSessions` 后逐 sid `GetSessionLease`。
- 目录新增可选接口 `GetSessionLeases(ctx context.Context, sessionIDs []string) ([]*cluster.ClusterSessionLease, error)`（`internal/cluster/contracts.go`；返回按入参位置对齐、缺失为 nil）；Redis 实现 pipeline `MGET`（`pkg/redisbroker/cluster_directory.go`）；sim（`internal/cluster/sim/directory.go`）与 noop（`internal/runtime/cluster_state.go`）同步实现。
- `ExpandUserSessions` 优先用批量接口；目录不支持时回退逐个（接口断言）。过滤语义不变：lease 存在、`lease.UserID` / `Namespace` 匹配、过期清理逻辑保留。
- 1 万会话的展开 = 1 次往返。

## 3. b) lastApplied 会话级化

- 现状：`node.go:64-66` `lastApplied map[string]map[string]uint64`（ch → session → gen），`onOccupancy`（约 1597–1629）在 `occMu` 下读写，永不清理。
- 目标：per-Session 的 `occupancyGen map[string]uint64`（ch → gen，放 `internal/session/session.go` 的 Session 结构，会话锁或独立小 mutex）；`onOccupancy` 的去重判定 / 推进改读该 map。
- 清理：`UntrackChannel`（exact 订阅移除）删该频道条目；`Close` 整表丢弃。wildcard 订阅者没有 per-channel 订阅条目——其条目靠会话生命周期兜底（设计 §3.4 已记录该修正）。
- 语义不变：同 `(ch, session)` 的 `gen <= last` 判定丢弃、`gen` 推进、`ErrLateOccupancy`、`OccupancyGenDiscards` 指标。

## 4. c) HTTP 代理连接池

`internal/proxy/http.go:92-96` 的 `http.Transport` 增加：`MaxIdleConnsPerHost: 100`、`MaxIdleConns: 256`、`IdleConnTimeout: 90 * time.Second`（既有 TLS 配置保持不动）。

## 5. d) auth_timeout

- `internal/proxy`：配置结构新增 `AuthTimeout`（yaml 键 `auth_timeout`，默认 5 s；0 视为未配置 → 5 s；校验 > 0）。只作用于 `$authenticate` 的 `Authenticate` 调用；RPC 与 ACL 等其它方法仍用 `Timeout`（默认 30 s，`DefaultRPCTimeout`）。
- 实现位置：各 Proxy 实现（`http.go` / `grpc.go`）的 Authenticate 路径应用 `AuthTimeout`；或 `proxy.go` 调用侧包 ctx——选最小侵入的一种，报告里写明选择。
- `internal/config/config.go`：proxy 段新增键、解析与校验；`cmd/server/envconfig.go`：允许清单补环境变量覆盖；对应两个既有测试补用例。

## 6. 测试与验收

- a：fake / sim 目录的批量接口测试（位置对齐、缺失 nil、过滤语义）+ Redis 集成（REQUIRED）下的展开用例。
- b：既有 occupancy / presence 测试全绿；新增"取消订阅后条目清理""Close 后整表清理"用例。
- c/d：config 解析 / 默认 / 校验用例；Authenticate 用 `auth_timeout`、RPC 用 `timeout` 的选择用例。
- 命令（Redis 已在 127.0.0.1:6379）：

  MESSAGELOOP_TEST_REDIS_REQUIRED=1 go test ./internal/runtime/... ./internal/session/... ./internal/proxy/... ./pkg/redisbroker/... ./internal/cluster/... ./internal/config/... ./cmd/server/... -race

## 7. 非目标

- 不动 Redis 控制面键布局（S1M-09 起）；不做鉴权缓存（`auth_cache_ttl` 是 S1M-15）；不动准入控制（S1M-14）。