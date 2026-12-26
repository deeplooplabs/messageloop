# loadgen

MessageLoop load generator (S1M-07): a WebSocket / gRPC client fleet that
soaks a server or cluster with connections, subscriptions, publications and
churn, and reports what the million-connection design's acceptance criteria
are read from — disconnect codes, reconnects, resume latency, end-to-end
latency and per-channel sequence gaps. The scenario matrix itself is
S1M-08/S1M-21 (design `docs/design/2026-12-26-million-connection-cluster.md`
§7); this tool is the harness.

## Build and run

```bash
go build ./cmd/loadgen          # from the repository root
go run ./cmd/loadgen -help
```

`loadgen` uses only the Go SDK's public surface (`sdks/go`, wired into the
root module via a `replace` directive) — `Dial` / `DialGRPC`,
`WithClientID` / `WithToken`, `WithAutoReconnect(true)` (full-jitter backoff
defaults), `Publish`, `OnMessage` / `OnError` / `OnReconnecting` /
`OnReconnected`, `SessionID`.

## Flags

| Flag | Default | Meaning |
| --- | --- | --- |
| `-endpoint` | `ws://127.0.0.1:9080/ws` | Client endpoint. A bare `host:port` is gRPC (same classification as the SDK's `addrScheme`); `ws://`/`wss://` (and http/https aliases) are WebSocket. QUIC/KCP deliberately do not participate (design §7). |
| `-conns` | `100` | Total connections to hold. |
| `-ramp` | `0` | Connections per second; `0` connects everything at once (bounded to 256 concurrent dials). |
| `-sub-per-conn` | `1` | Subscriptions per connection: 1 room channel + n-1 exclusive channels. |
| `-pub-rate` | `0` | Total publications per second across rooms; `0` is a pure connection soak. |
| `-room-size` | `10000` | Subscribers per room channel (the ten-thousand-seat room pressure shape). |
| `-churn` | `0` | Percent of live connections kicked and auto-resumed every minute. Requires `-admin-addr`. |
| `-duration` | `60s` | Run duration before the report is printed. SIGINT/SIGTERM stop early. |
| `-admin-addr` | `""` | Server API gRPC address (`server.api.addr`) used for churn kicks. |
| `-admin-token` | `""` | Server API bearer token (`server.api.auth_tokens`); empty works on APIs that allow anonymous calls. |
| `-token` | `""` | Client auth token for `require_auth` deployments. |
| `-namespace` | `dev` | Session namespace; every channel is `<namespace>:...` (namespaced channel grammar, `pkg/topics`). |
| `-json` | `false` | Print a single-line JSON report (S1M-08 consumes it) instead of text. |

## Channel model

- `R = ceil(conns / room_size)` rooms. Connection `i` subscribes
  `<ns>:loadgen.room.<floor(i/room_size)>` — room members share the broadcast
  pressure exactly.
- With `-sub-per-conn > 1`, connection `i` additionally subscribes
  `<ns>:loadgen.conn.<i>.<k>` for `k` in `[0, sub-per-conn-2]`. Exclusive
  channels carry subscription state and resume cost, never publish traffic.
- Publications go only to room channels, round-robin over the room set;
  each publication is sent by a random connected client. Payload JSON:
  `{"user": "loadgen-user-<i>", "seq": <n>, "sent_at_unix_nano": <ns>}` —
  e2e latency is receiver `now - sent_at_unix_nano`.
- Identity: user `loadgen-user-<i>`, ClientID `loadgen-conn-<i>-1`. The
  SDK's `AutoReconnect` reuses the dial-time ClientID on every resume (the
  public surface has no per-reconnect ClientID hook), so the trailing
  attempt number only changes on explicit re-dials, which loadgen does not
  perform.

## Churn

Every minute, `round(churn% × live connections)` connections are kicked via
the Server API `Disconnect` with code `3400` (`"loadgen churn"`) —
non-terminal and resumable, so the SDK auto-resumes the same way as the e2e
phase-10 shape. The request targets **sessions** (`DisconnectRequest.Sessions`
with each slot's current `SessionID()`), not users: anonymous deployments
(`require_auth` off — the smoke shape) never bind a user id, while session
ids are addressable in both modes.

## Observations

- **Disconnect codes**: `OnError` → `errors.As` `*messageloopgo.DisconnectError`
  → counted per code, with terminal (3503/3514) vs resumable sums.
- **Reconnects**: every `OnReconnecting` attempt counts once; `Reconnects`
  counts successful `OnReconnected` completions.
- **Resume latency**: first disconnect detection (`OnError` on a live slot)
  → `OnReconnected`, log-bucketed.
- **E2E latency**: `OnMessage` receive time − `sent_at_unix_nano` from the
  payload, log-bucketed. Cross-host deployments depend on NTP (known
  reporting caveat). The SDK's `OnMessage` surface does not carry the replay
  flag (that is a `ReceivedMessage` field), so recovery-replay frames are
  not filtered: anonymous deployments have none (sessions are not
  resumable), and in authenticated churn runs they appear as outlier
  buckets. The gap tracker tolerates backwards offsets by design.
- **Seq gaps**: per-channel adjacent differences of
  `Message.Metadata["offset"]` greater than 1, each counted as one gap
  event; the report aggregates total events, channels affected, and the
  worst single channel.
- **Histograms**: log buckets from 10µs to 30s, each bucket 1.5× the
  previous; p50/p90/p99/p99.9 interpolate linearly inside the target bucket
  (bucket-accurate, dependency-free).
- **Shutdown**: `-duration` reached or SIGINT/SIGTERM → stop ramp, publishes
  and churn → wait for in-flight reconnects to settle (≤ 10s) → report.
  Report fields: `uptime_ms`, `conns_established` / `conns_active` /
  `conns_failed`, `disconnect_codes` (+ terminal/resumable sums),
  `reconnect_attempts` / `reconnects`, `resume_latency`, `e2e_latency`,
  `seq_gaps`, `publishes_total`, `subscriptions_total`, plus the effective
  configuration block.

## Whole-machine smoke

Terminal 1 — a standalone server. `config-example.yaml` routes every RPC to
the chatroom demo backend (its `proxy:` section), so a loadgen-only machine
smoke uses a minimal config: memory broker, no proxy, `require_auth` off
with the static namespace `dev`, Server API bearer tokens on the loopback
API:

```yaml
# /tmp/loadgen-smoke-config.yaml
server:
  http:
    addr: "127.0.0.1:8080"
  api:
    addr: "127.0.0.1:9091"
    auth_tokens:
      - "change-me-admin-token-min-20-chars"
  namespace: "dev"
  authorizer:
    default:
      history: true
      presence: true
      recover: true
      survey: false

transport:
  websocket:
    addr: ":9080"
    path: "/ws"
  grpc:
    addr: ":9090"

broker:
  type: memory
```

```bash
go run ./cmd/server --config /tmp/loadgen-smoke-config.yaml
```

Terminal 2 — soak with publish traffic:

```bash
go run ./cmd/loadgen \
  -conns 50 -duration 10s -sub-per-conn 2 -pub-rate 20 -room-size 10
```

Expected (observed): `established 50 / target 50`, `subscriptions 100`,
`publishes 200` with `e2e latency` holding `2000` samples (200 publications
× 10 subscribers per room), `seq gaps` zero, no panic. Churn shape:

```bash
go run ./cmd/loadgen -conns 50 -duration 70s -room-size 10 \
  -churn 20 -admin-addr 127.0.0.1:9091 \
  -admin-token change-me-admin-token-min-20-chars -json
```

Expected (observed, JSON shape): `churn_kicks 10` on the first minute tick,
`disconnect_codes {"3400": 10}` all resumable, `reconnects 10`, ten
resume-latency samples in the tens-to-hundreds-of-ms buckets (SDK full-jitter
backoff), `conns_active 50`.

## Unit tests and companion benchmarks

```bash
go test ./cmd/loadgen/...
go test ./internal/session/ -run '^$' -bench BenchmarkHubBroadcastPublications -benchtime=10x
go test ./pkg/redisbroker/ -run '^$' -bench BenchmarkRedisBrokerPublish -benchtime=100x   # needs Redis
go test ./internal/runtime/ -run '^$' -bench BenchmarkResumeRemote -benchtime=5x          # needs Redis
```

The three benchmarks are the M0 baselines S1M-08 samples: hub broadcast
fan-out at S = 100 / 1k / 1w / 3w, one Redis round trip per broker publish,
and the cross-node remote resume path (lease CAS → takeover → subscription
restore) at 1 / 10 / 50 subscriptions.
