# Deployment Guide

This guide covers running MessageLoop in production environments.

## Single Binary Deployment

MessageLoop compiles to a single static binary with no runtime dependencies (unless you use the Redis broker).

```bash
go build -o messageloop ./cmd/server
./messageloop --config ./config.yaml
```

## Listener Model

A single MessageLoop process exposes four required network listeners plus optional QUIC/KCP listeners:

| Listener | Config Key | Purpose | Default |
| --- | --- | --- | --- |
| WebSocket | `transport.websocket.addr` | Client pub/sub traffic | None (required) |
| gRPC streaming | `transport.grpc.addr` | Client pub/sub traffic | None (required) |
| QUIC | `transport.quic.addr` | Client pub/sub traffic over UDP | Empty (disabled) |
| KCP | `transport.kcp.addr` | Client pub/sub traffic over UDP (KCP reliability + TLS overlay) | Empty (disabled) |
| Server API (gRPC) | `server.api.addr` | Server-side API for backend integration | None (required) |
| HTTP admin | `server.http.addr` | Health checks and Prometheus metrics | `127.0.0.1:8080` |

Bind client-facing listeners to public interfaces and the Server API + admin HTTP listeners to private/loopback interfaces.

## TLS Configuration

WebSocket, client gRPC, and Server API listeners support optional TLS. QUIC always requires TLS 1.3 (`tls` cert/key, or `insecure: true` for a self-signed development certificate). KCP provides no encryption of its own and is always served behind a TLS overlay with the same cert/key / `insecure: true` options; clients must dial with the same `data_shards`/`parity_shards` FEC settings as the server.

```yaml
transport:
  websocket:
    addr: ":9080"
    tls:
      cert_file: "./certs/server.crt"
      key_file: "./certs/server.key"
  grpc:
    addr: ":9090"
    tls:
      cert_file: "./certs/server.crt"
      key_file: "./certs/server.key"

server:
  api:
    addr: "127.0.0.1:9091"
    tls:
      cert_file: "./certs/admin.crt"
      key_file: "./certs/admin.key"
```

For WebSocket, TLS turns the listener into a `wss://` endpoint. For gRPC, standard gRPC TLS applies.

## Server API Authentication

Protect the Server API with static superadmin tokens in production:

```yaml
server:
  api:
    auth_tokens:
      - "your-secret-token-of-at-least-20-chars"
```

Each token must be at least 20 characters (config Validate enforces it); the list form makes rotation window-free (add new → rolling restart → drop old). Clients must include the token as a `authorization: Bearer <token>` gRPC metadata header. API keys verified by a backend proxy are also supported via a `proxy[].api_auth: true` assignment — see the [Server API reference](developer/03-server-api.md).

**Rename migration (Admin API → Server API)**: the config block was renamed from `server.grpc_admin` to `server.api` with no compatibility alias. Update environment variables accordingly: `MESSAGELOOP_SERVER_GRPC_ADMIN_ADDR` → `MESSAGELOOP_SERVER_API_ADDR`, `MESSAGELOOP_SERVER_GRPC_ADMIN_AUTH_TOKENS` → `MESSAGELOOP_SERVER_API_AUTH_TOKENS` (same for `_ALLOW_INSECURE`, `_AUTH_CACHE_TTL`, `_TLS_CERT_FILE`, `_TLS_KEY_FILE`). Prometheus metric names changed too (`messageloop_admin_*` → `messageloop_server_api_*`), so dashboards and alerts need the new names. The full mapping is in the [configuration reference](developer/02-configuration.md).

## Health And Metrics

- **Health**: `GET http://<server.http.addr>/health` returns `200 OK` when the server is ready.
- **Prometheus metrics**: `GET http://<server.http.addr>/metrics` returns standard Prometheus-format metrics.

Key metrics:

| Metric | Type | Description |
| --- | --- | --- |
| `messageloop_connections_total` | Gauge | Current active connections |
| `messageloop_subscriptions_total` | Gauge | Current active subscriptions |
| `messageloop_messages_published_total` | Counter | Total messages published |
| `messageloop_messages_delivered_total` | Counter | Total messages delivered |
| `messageloop_delivery_failures_total` | Counter | Failed delivery attempts |

## Broker Selection

### Memory Broker

Default. No external dependencies. Suitable for single-node deployments.

```yaml
broker:
  type: memory
```

- History is kept in a per-channel ring buffer (default 256 entries).
- All data is lost on restart.

### Redis Broker

Required for multi-node deployments. Uses Redis Streams for history and Redis Pub/Sub for cross-node delivery.

```yaml
broker:
  type: redis
  redis:
    addr: 127.0.0.1:6379
    password: "secret"
    db: 10
    pool_size: 10
    min_idle_conns: 5
    max_retries: 3
    stream_max_length: 10000
    history_ttl: "24h"
```

Redis requirements:

- Redis 7.0+ recommended.
- Use a dedicated database number (`db`) to avoid key collisions.
- Ensure sufficient memory for stream storage.

Broker epoch note:

- The broker keeps a cluster-wide epoch in the key `ml:broker:epoch` (first node to start creates it). Client recovery offsets are only trusted when the client's epoch matches this value, so the epoch must remain stable across node restarts.
- **If you flush/clear the streams, also delete the `ml:broker:epoch` key**; otherwise clients that carry stale offsets would silently skip messages instead of recovering from the beginning. (Deployments upgraded from the pre-S1M-09 generation must first `RENAME ml2:broker:epoch ml:broker:epoch` — see the [configuration reference](developer/02-configuration.md).)

## Multi-Node Cluster

Enable the Redis-backed control plane for distributed session management:

```yaml
cluster:
  enabled: true
  node_id: node-a    # Must be unique per node
  backend: redis
  hmac_key_file: /run/secrets/cluster-hmac.key    # Or hmac_key; required, >= 32 bytes (see below)
```

Cluster capabilities:

- **Session ownership**: Each session is owned by exactly one node.
- **Remote session resume**: Clients reconnecting to a different node can resume their session.
- **Cluster-wide survey**: Survey requests fan out to all nodes.
- **Command deduplication**: Cluster commands are deduplicated across nodes.
- **Projection repair**: Automatic reconciliation of stale session state.

All nodes in a cluster must:

1. Share the same Redis instance and database.
2. Use `broker.type: redis` with identical broker settings.
3. Have unique `cluster.node_id` values.
4. Share the same command-bus HMAC key (see below).

### Cells: namespace-to-cell routing (S1M-19)

For million-connection scales a cluster is split into **cells**: each cell is a
group of nodes sharing the same Redis pipeline and control plane, and each
namespace belongs to **exactly one cell**. Declare the routing table on every
node (identical content cluster-wide is the safe form):

```yaml
cluster:
  enabled: true
  node_id: node-a          # unique per node within the cell
  backend: redis
  cell_id: cell-a          # defaults to "default"
  cells:
    - cell_id: cell-a
      namespaces: ["acme-*", "beta"]
      endpoints:           # per-transport client addresses of THIS cell
        websocket: "ws://cell-a.example.com:9080"
        grpc: "cell-a.example.com:9090"
    - cell_id: cell-b
      namespaces: ["gamma"]
      endpoints:
        websocket: "ws://cell-b.example.com:9080"
        grpc: "cell-b.example.com:9090"
        # quic: "quic://cell-b.example.com:4433"   # optional transports
        # kcp: "kcp://cell-b.example.com:29900"
```

Facts to plan around:

- **Namespace globs** use a small dialect: `*` (all), `prefix*` (literal
  prefix over the `[a-z0-9-]` namespace identifiers; the prefix may end with
  `-`, e.g. `acme-*` matches `acme-alpha`), or an exact identifier. `**` and
  embedded stars are rejected at startup. Cross-entry glob overlap is a
  config-validation error (one namespace, one cell).
- **A `cells` table missing this process's own `cell_id` is a startup
  WARNING, not a refusal** (cross-process consistency is unverifiable). An
  empty table disables cell routing entirely — both routing checkpoints pass
  through and behavior matches the pre-cell server (the rollback form).
- **Routing checkpoints**: a connect whose resolved namespace belongs to
  another cell is answered with `Redirect{WRONG_CELL, endpoint}` (endpoint
  picked for the connection's own transport) followed by disconnect **3516**.
  A resume whose echoed `Connect.cell_id` names a foreign known cell is sent
  home the same way; same cell, empty echo, or unknown id resumes normally.
- **Endpoint schemes**: the Go SDK only follows a Redirect endpoint whose
  scheme matches its own transport (`ws`↔`ws`, `wss`↔`wss`, `grpc`↔`grpc`,
  `quic`↔`quic`, `kcp`↔`kcp`). **A bare `host:port` endpoint classifies as
  grpc-scheme: QUIC and KCP clients ignore it, and a WebSocket client would
  too** — WebSocket endpoints must be full `ws://host:port/path` URLs, and
  cell entries serving QUIC or KCP need the explicit `quic:`/`kcp:` prefix
  (as in the commented lines above) for those clients to be steered. Only a
  gRPC endpoint may stay bare.
- The Server API and the cluster control plane are unchanged by cells; the
  registry (proxy-backend discovery) is unrelated to cell topology.

**Security note (cluster command bus):** cluster commands (disconnect, takeover, publish, survey) are delivered to each node incarnation's Redis Stream inbox (at-least-once via a consumer group, PR-KA-C3) and their replies travel over Redis Pub/Sub; both directions are protected by an **HMAC-SHA256 hard gate** (PR-KA-B4, see `internal/cluster/hmac` and the package comment in `pkg/redisbroker/cluster_command_bus.go`). The key comes only from node configuration — `cluster.hmac_key` or `cluster.hmac_key_file` (at least 32 bytes; a key file's single trailing newline is trimmed). Startup is refused when the cluster is enabled without exactly one key source, and the bus itself rejects a short key. The key is never written to any Redis key, stream entry, publish payload, log line, or metrics label. Unsigned, badly signed, or clock-skewed (±30s) commands are rejected before claiming or handling (and still XACKed so they are not redelivered), and forged replies never count as success; rejections are counted in `messageloop_cluster_command_hmac_reject_total{reason}`. Commands still carry an `IssuedBy` audit field (sender `node_id`), which is forgeable and informational only. Redis network isolation remains recommended as defense in depth (private network, authentication/firewalling, and separate ACLs for the control-plane vs data-plane where available), but it is no longer the only boundary.

## Resource Limits

Protect the server from resource exhaustion:

```yaml
server:
  limits:
    max_connections: 20000              # Per-node total connection ceiling
    max_connections_per_user: 3         # Limit concurrent sessions per user ID
    max_subscriptions_per_client: 100   # Limit channels per client session
    max_publishes_per_second: 50        # Rate limit publishes per client
    max_message_size: 65536             # Max inbound message size in bytes
    # max_pending_connections: 5000     # pointer key: omitted = 5000, explicit 0 = unlimited
    # max_connects_per_second: 1000     # pointer key: omitted = 1000, explicit 0 = unlimited
```

All limits default to `0` (unlimited) when not set — with one deliberate
exception: the two pointer admission keys (`max_pending_connections`,
`max_connects_per_second`) are **active by default** (5000 pending / 1000
connects per second) so a stock deployment already sheds connection storms.
Because they are pointer fields, **omitting a key and setting it to `0` mean
different things**: omitted takes the active default, an explicit `0` means
unlimited.

The three admission keys are enforced per node **before any authentication
or session traffic** (handshake token bucket, pending-connection ceiling,
total-connection ceiling). A rejected connect gets the fixed two-frame
sequence: `Redirect{SERVER_BUSY, retry_after_ms}` (uniform random 1–5 s so
rejected clients do not return in lockstep) followed by disconnect code
**3515** (`ServerBusy`). The same shape rejects over-limit resumes
(`cluster.max_concurrent_resumes`).

### Client Reconnect Behavior (Redirect And Auto-Reconnect)

`retry_after_ms`, the reconnect backoff jitter, and Redirect endpoint dialing
only matter to clients with **automatic reconnection enabled** — the SDK
defaults differ: the Go SDK's `AutoReconnect` defaults to `false`, the
TypeScript SDK's to `true`. Deployments that rely on Redirect steering
(admission rejects, drain, wrong-cell) must either enable auto-reconnect in
their Go clients or drive reconnection themselves and honor the
`Redirect{retry_after_ms, endpoint}` frames. With auto-reconnect on, a
client honors `retry_after_ms` before dialing and dials the Redirect's
`endpoint` (when non-empty and scheme-compatible); see the cell endpoint
scheme notes in [Multi-Node Cluster](#multi-node-cluster).

## Large-Channel Policy Recommendations (10k-Subscriber Rooms)

Big rooms are governed by channel policy, not by adaptive code — pick the
shape per product semantics:

```yaml
server:
  authorizer:
    rules:
      - pattern: "room.big.*"    # 10k-subscriber room
        history_size: 128         # replay storm: dead-node first screen <=128 per subscriber (<=64 at 100k scale)
        presence: false           # shape 1: join/leave not part of the product (cheapest — zero join fan-out)
        # presence: true          # shape 2: live join indicators wanted —
        # presence_batching: true #   batch instead of per-event frames (100ms window => <=10 frames/s per subscriber)
        max_survey_subscribers: 256        # survey gate rejects 10k-subscriber channels by default
        presence_snapshot_limit: 256       # presence snapshot client-list cap
        batching: true                     # per-channel batching override (false keeps a channel unbatched)
```

The governance principle: cap the per-channel surfaces with policy
(`max_survey_subscribers` gate, `presence_snapshot_limit`, per-channel
`batching` / `presence_batching` overrides) instead of adding adaptive
server code — explicit policy keeps capacity planning arithmetic honest.

## Idle Connection Management

```yaml
server:
  heartbeat:
    idle_timeout: "300s"
```

Clients that send no messages (including pings) within the idle timeout are disconnected with a `DisconnectIdleTimeout` (3511) code. Clients should send periodic `Ping` messages to keep connections alive.

## WebSocket Options

```yaml
transport:
  websocket:
    addr: ":9080"
    path: "/ws"
    compression: true          # Enable permessage-deflate
    write_timeout: "10s"       # Timeout for writing to client
    allow_all_origins: true    # Development only; set to false in production
    allowed_origins:           # Explicit origin allowlist
      - "https://app.example.com"
```

## Proxy Backend Integration

Route RPC requests and lifecycle hooks to backend services:

```yaml
proxy:
  - name: main-backend
    endpoint: "backend:10091"
    timeout: "30s"
    grpc:
      insecure: true
    routes:
      - channel: "*"
        method: "authenticate"
      - channel: "api.*"
        method: "rpc"
```

Proxy hooks (in order of client lifecycle):

1. `authenticate` — Validate connection token, return user info.
2. `subscribe_acl` — Allow or deny channel subscription.
3. `publish_acl` — Allow or deny channel publish.
4. `on_connected` — Notification after successful connect.
5. `on_subscribed` — Notification after successful subscribe.
6. `on_unsubscribed` — Notification after unsubscribe.
7. `on_disconnected` — Notification after disconnect.

## Service Discovery (Registry-Backed Proxies)

For multi-instance backends (e.g. stateful battle servers), a proxy entry can
point at a registry service name instead of a static endpoint. Messageloop
discovers the healthy instances through the service registry and routes each
RPC deterministically (v1.1; see the [design](design/2026-10-15-rpc-consistent-hash-routing.md)
and the [developer guide](developer/03-server-api.md#proxy-后端服务发现) for the
publisher contract):

```yaml
registry:
  enabled: true
  backend: redis            # "redis" today; consul planned
  redis:                    # UNSET fields inherit broker.redis field-by-field
                            # (explicit values win). The registry ALWAYS uses an
                            # independent connection pool, never the broker's.
    # addr: 127.0.0.1:6379  # default: broker.redis.addr (required after inheritance)
    # db: 0                 # default: broker.redis.db
    key_prefix: "ml2:registry/"

proxy:
  - name: battle
    service: acme-battle      # mutually exclusive with endpoint
    timeout: 30s
    routing:
      strategy: consistent_hash  # default; round_robin / random for stateless fleets
      key: channel               # keyed strategies only: "channel" (default) or "metadata:<name>"
    grpc:
      insecure: true
    routes:
      - channel: "acme:battle.*"
        method: "*"
```

Notes:

- The registry is **decoupled from the cluster**: it is proxy-backend
  discovery, not a cluster component. It works on a single node, with or
  without `cluster.enabled`, and each messageloop node holds its own resolver
  (independent Redis connection pool; key prefix differs from the cluster's).
- Backends self-register through the **built-in directory API**: when
  `registry.enabled`, the admin HTTP listener serves `/registry/v1/`
  (register / heartbeat / deregister / list; guarded by
  `server.http.auth_token` like the rest of the listener). Go backends use
  the stdlib-only `protocol/registrant` client (heartbeat every 10s, entry
  TTL 30s, re-register on expiry, deregister on graceful drain); other
  languages call the same four endpoints — see the
  [developer guide](developer/03-server-api.md#注册方契约战斗服). A SIGKILLed
  instance disappears when its TTL lapses (≤ 30s).

### Scaling Semantics

- With `consistent_hash` (default), the mapping is a pure function of
  `(service, key, instance set)` — Rendezvous hashing. Scaling the fleet from
  N to N+1 instances moves only ~1/N of the keys (to the newcomer); draining
  an instance moves exactly its keys to deterministic new owners. Every
  messageloop node computes the same mapping from the same snapshot, so
  routes converge cluster-wide with zero coordination.
- **State recovery is the backend's responsibility**: messageloop does not
  migrate or checkpoint scenario state when a key changes owner. Instances
  must persist or reconstruct their own state (or accept the loss — the
  proposal explicitly accepts "instance death loses in-memory state").
- There is **no passive health probing** on the redis registry backend: a
  crashed instance is reaped by TTL (≤ 30s); a live-but-stuck instance stays
  in the snapshot and is absorbed by the proxy `timeout` (fail-fast
  `PROXY_ERROR`, no queueing, no drift).

### Metrics

Service-discovery proxies expose four dedicated metrics, all labeled by the
registry service name (`service`):

| Metric | Type | Description |
| --- | --- | --- |
| `messageloop_proxy_service_instances` | Gauge | Healthy instance count of the last resolver snapshot, including `0` while the service has no instances. |
| `messageloop_proxy_service_no_instance_total` | Counter | Requests rejected because the service had no healthy instance (client-visible `PROXY_ERROR`). A rising rate with `instances == 0` means the backend fleet is gone. |
| `messageloop_proxy_service_key_fallback_total` | Counter | RPCs whose `metadata:<name>` routing key was missing or empty and fell back to the channel (keyed strategies only). Sustained growth usually means producers are not setting the metadata field. |
| `messageloop_proxy_service_membership_events_total` | Counter | Instance joins/leaves observed at the proxy's connection pool (`event` = `join`/`leave`): `join` = first connection dialed to an instance, `leave` = pooled connection pruned because the instance left the snapshot. Each event also logs an Info line with the instance ID and endpoint. |

RPC latency keeps flowing through the existing
`messageloop_rpc_duration_seconds` histogram (see
[Health And Metrics](#health-and-metrics)).

## Graceful Shutdown

The server handles `SIGINT` and `SIGTERM` signals with a fixed four-step
drain protocol (S1M-15) — there is no second shutdown mode:

1. **Readiness to zero**: `BeginDrain` flips the health bit — `/health`
   answers 503 with `status: "draining"` so load balancers stop routing new
   traffic — and all client listeners close (the admin HTTP listener stays up
   until the platform Stop so the draining state remains observable).
2. **Per-session DRAIN**: every session receives
   `Redirect{DRAIN, retry_after_ms}` with a per-session value drawn uniformly
   from `[0, drain_window)` and is then closed with disconnect code **3516**
   (`ServerDraining`) — the Redirect frame always precedes the disconnect;
   the reconnect stagger is entirely the clients' `retry_after` job.
3. **Wait the window**: the node waits `server.shutdown.drain_window`
   (default `10s`) plus a 5 s close grace for clients to leave on their own.
4. **Fallback and teardown**: `DrainAll(3516)` closes anything still
   attached, then the existing shutdown flow runs (batcher final flushes,
   cluster control plane, proxy connections).

Config constraints (enforced at startup): `drain_window` must be positive
and satisfy `drain_window + 10s <= ProcessShutdownBudget (30s)` — the same
30 s budget `cmd/server` passes to the process termination grace, so a
started drain can never be cut off mid-flight. Disconnect code 3503
(`ForceNoReconnect`) is no longer used by the shutdown path: every
shutdown-driven close is 3516; 3503 remains a reserved definition reachable
only through a caller-specified code on the Server API `Disconnect` RPC.

## Docker

The repository carries a production [`Dockerfile`](../Dockerfile): a multi-stage build (Go builder → Alpine runtime, non-root user) that bakes in [`configs/docker.yaml`](../configs/docker.yaml) as the container default config and health-checks `/health` on port 8080.

```bash
docker build -t messageloop --build-arg VERSION=$(git rev-parse --short HEAD) .
docker run --rm -p 9080:9080 -p 8080:8080 messageloop
```

Exposed ports: 9080 (WebSocket), 9090 (client gRPC), 9091 (Server API gRPC), 8080 (health/metrics).

### Environment Variable Overrides

Every key present in `configs/docker.yaml` can be overridden at runtime with a `MESSAGELOOP_`-prefixed environment variable (dotted path → underscores), so a container can be reconfigured without rebuilding the image:

```bash
docker run --rm -p 9080:9080 \
  -e MESSAGELOOP_BROKER_TYPE=redis \
  -e MESSAGELOOP_BROKER_REDIS_ADDR=redis.internal:6379 \
  -e MESSAGELOOP_BROKER_REDIS_STREAM_APPROXIMATE=true \
  -e MESSAGELOOP_SERVER_NAMESPACE=prod \
  -e MESSAGELOOP_SERVER_API_AUTH_TOKENS=secret-token-of-at-least-20-chars \
  messageloop
```

Environment values win over the config file. The full overridable key table lives in `cmd/server/envconfig.go`; string slices take comma-separated values (e.g. `MESSAGELOOP_TRANSPORT_WEBSOCKET_ALLOWED_ORIGINS=https://a.example.com,https://b.example.com`). Recent additions to the whitelist: `MESSAGELOOP_SERVER_BROADCAST_ENABLED`, the `MESSAGELOOP_SERVER_PRESENCE_BATCHING_MAX_DELAY/_MAX_EVENTS/_MAX_BATCH_BYTES` trio (bare keys only take effect once the YAML seeds the `presence_batching` block — the block itself stays config-file-only), `MESSAGELOOP_SERVER_SHUTDOWN_DRAIN_WINDOW`, the admission trio `MESSAGELOOP_SERVER_LIMITS_MAX_CONNECTIONS/_MAX_PENDING_CONNECTIONS/_MAX_CONNECTS_PER_SECOND`, `MESSAGELOOP_BROKER_REDIS_LIVE_CONNECTIONS`, `MESSAGELOOP_CLUSTER_CELL_ID` and the cluster control-plane period/rate keys. Authorizer rules, proxy backends, and the `cluster.cells` table (a list of structs) are config-file-only — mount a custom YAML and start with `command: ["--config", "/path/to/your.yaml"]` (the image entrypoint appends the default config path as CMD, so overriding `command` replaces it).

To deploy on the [Dokploy](https://dokploy.com) platform, see [`docker/dokploy/README.md`](../docker/dokploy/README.md) — a ready-made Docker Compose template (MessageLoop + Redis) with Traefik domain routing declared via labels (WebSocket `wss://…` and gRPC TLS→h2c domains), environment-variable-driven configuration, and a step-by-step Chinese deployment guide.

## Production Checklist

- [ ] Bind the admin HTTP and Server API listeners (`server.http.addr`, `server.api.addr`) to loopback or private interfaces.
- [ ] Set `server.api.auth_tokens` to strong secrets (each ≥ 20 characters).
- [ ] Disable `allow_all_origins` on the WebSocket transport; use `allowed_origins` instead.
- [ ] Configure TLS on client-facing listeners or terminate TLS at a load balancer.
- [ ] Set appropriate resource limits (`max_connections`, `max_connections_per_user`, `max_publishes_per_second`); review the active admission defaults (`max_pending_connections` 5000, `max_connects_per_second` 1000) against your LB behavior.
- [ ] Set `server.shutdown.drain_window` so the four-step drain fits your orchestrator's termination grace (`drain_window + 10s <= 30s`); confirm load balancers honor the `/health` 503 `draining` signal.
- [ ] Enable `compression: true` on WebSocket for bandwidth savings.
- [ ] For multi-node: ensure all nodes share the same Redis and have unique `node_id`; for cell splits, deploy an identical `cluster.cells` table everywhere and use transport-correct endpoint schemes (`ws://` URLs, `quic:`/`kcp:` prefixes).
- [ ] Monitor `/health` and `/metrics` endpoints.
- [ ] Set `require_auth: true` if all connections must present a token.
