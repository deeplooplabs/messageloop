# loadgen

MessageLoop load generator (S1M-07, extended by S1M-21): a WebSocket / gRPC
client fleet that soaks a server or cluster with connections, subscriptions,
publications and churn, and reports what the million-connection design's
acceptance criteria are read from — disconnect codes, reconnects, resume
latency, end-to-end latency and per-channel sequence gaps — plus the S1M-21
assertion faces: presence-event counters, periodic `/metrics` scrapes of the
server's admin endpoint, progressive checkpoint lines and event markers.
The scenario matrix itself is design
`docs/design/2026-12-26-million-connection-cluster.md` §7; the executable
form is the S1M-21 campaign (`scripts/campaign.sh`, report
`docs/testing/s1m-21-loadtest-report.md`, full-scale runbook
`docs/testing/s1m-21-runbook.md`).

## Build and run

```bash
go build ./cmd/loadgen          # from the repository root
go run ./cmd/loadgen -help
```

`loadgen` uses only the Go SDK's public surface (`sdks/go`, wired into the
root module via a `replace` directive) — `Dial` / `DialGRPC`,
`WithClientID` / `WithToken`, `WithAutoReconnect(true)` (full-jitter backoff
defaults), `Publish`, `OnMessage` / `OnPresence` / `OnError` /
`OnReconnecting` / `OnReconnected`, `SessionID`.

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
| `-endpoints` | `""` | Comma-separated client endpoint list for cluster fleets: connection `i` dials `list[i mod n]` for its whole life (the SDK auto-reconnect dials its original address unless a Redirect steers it). Every entry must classify as the same transport as `-endpoint`; duplicates are refused. Empty = `-endpoint` only. |
| `-metrics-addr` | `""` | Admin HTTP address (`server.http.addr`) scraped every 5 s (fixed constant: assertion rates are per this window) and embedded in the report as `server_metrics`. Bare `host:port` gets `http://` prepended. Empty disables scraping. |
| `-metrics-token` | `""` | Admin HTTP bearer token (`server.http.auth_token`) sent as `Authorization: Bearer` with every scrape. |
| `-checkpoint` | `0s` | Emit one self-contained progressive JSON snapshot line per interval on stdout (also accumulated into the report's `checkpoints` array): uptime, active/established counts, received/publish counters, disconnect-code map, resume/e2e percentile anchors, seq gaps, presence counters and the latest server-metrics readings. The 24 h long-run anti-loss floor and drift curve source. `0` disables. |
| `-json` | `false` | Print a single-line JSON report (the campaign consumes it) instead of text. |

### Event markers

`SIGUSR1` appends a timeline marker — printed as one
`{"loadgen_event":{...}}` JSON line (wall-clock `wall_unix_ms` + `uptime_ms`)
and kept in the report's `events` array. The campaign script raises it
around fault injections (node kill, Redis restart, drain trigger) so the
report carries the fault anchors aligned with the campaign `.log`'s wall
clock. There is deliberately no flag for this (spec §2a took the simplest
form that keeps one clock).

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

## Presence observation

Every presence event the fleet receives feeds the report's `presence`
block: per-channel join/leave counters, `self_join_events` /
`self_leave_events` (events whose session id equals the receiving
connection's own — receiving one is a server defect: the actor is excluded
from its own join/leave fan-out), unknown-action events and the per-channel
`join_leave_delta` (joins − leaves; non-zero deltas on a fleet that fully
joined and left are the client-visible face of orphaned presence). The
callback is always wired and costs nothing on runs whose channels carry no
presence (the server only emits events for `presence: true` channels).

Not client-assertable from loadgen: in-frame **gen monotonicity**. The wire
`PresenceEvent` carries `OccupancyGen`, but the SDK's public
`messageloopgo.PresenceEvent` type does not expose it (`sdks/go` is
read-only for S1M-21) — callback delivery order still inherits the in-frame
order, and the frame rate itself is asserted server-side via
`messageloop_presence_batch_flush_seconds_count` deltas. Registered as a
deviation in the campaign report.

## Server-metrics face

With `-metrics-addr`, every 5 s scrape folds the admin endpoint's
Prometheus text (parsed by a minimal in-repo reader — no new dependency)
into the role table at the top of `metrics.go`; that table is the only
place server metric names appear. Report roles (level + counter delta/rate
+ worst-interval rate): `connections_ws` / `connections_grpc`,
`subscriptions`, `messages_published` / `messages_delivered` /
`delivery_failures`, `presence_batch_frames` / `presence_batch_events` /
`presence_failures`, `broadcast_batch_frames`, `recovery_attempts` /
`recovery_truncated` / `recovery_gaps` / `recovery_publications`,
`live_gap_notices`, `redirects_sent` (the drain gate's reading),
`orphan_sessions`, `dual_activation_observations`,
`heartbeat_idle_disconnects`, `server_api_auth_requests`,
`auth_cache_misses`.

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
- **Seq gaps**: per-(connection, channel) adjacent differences of
  `Message.Metadata["offset"]` greater than 1, each counted as one gap
  event; the report aggregates total events, channels affected, the worst
  single channel, and `stream_offset_channels`. The offset family is
  auto-classified per channel: the memory broker assigns dense per-channel
  seqs (1,2,3,… — gap logic applies), while the redis broker's wire offset
  is the redis **stream ID** (ms-timestamp « 16 | seq — monotonic,
  non-dense BY DESIGN). A jump above 2^24 classifies the channel as
  stream-offset; its jumps stop counting (reported separately). Without
  this classification a redis run counts nearly every delivery as a "gap"
  (the 1k calibration measured 5874 "gaps" while the server counted zero
  drops — client received == server delivered, exactly; the probe measured
  ~2.1e8 adjacent deltas on a 5 msg/s channel). The redis-run continuity
  face is the equality of client `received_total` with the server's
  `messageloop_messages_delivered_total` delta plus zero
  `messageloop_live_gap_notice_total` / `messageloop_delivery_failures_total`.
- **Histograms**: log buckets from 10µs to 30s, each bucket 1.5× the
  previous; p50/p90/p99/p99.9 interpolate linearly inside the target bucket
  (bucket-accurate, dependency-free).
- **Shutdown**: `-duration` reached or SIGINT/SIGTERM → stop ramp, publishes
  and churn → wait for in-flight reconnects to settle (≤ 10s) → report.
  Report fields: `uptime_ms`, `conns_established` / `conns_active` /
  `conns_failed`, `disconnect_codes` (+ terminal/resumable sums),
  `reconnect_attempts` / `reconnects`, `resume_latency`, `e2e_latency`,
  `seq_gaps`, `publishes_total` / `received_total`, `presence`,
  `server_metrics`, `checkpoints`, `events`, `subscriptions_total`, plus
  the effective configuration block (including the `-endpoints` list).
- **Bounded-state note (long-run leak review)**: every accumulating
  structure in the report is bounded — per-channel gap/presence maps by the
  room count R = ceil(conns/room_size), disconnect-code counters by the
  fixed code domain, histogram buckets by the fixed log scale, checkpoints
  by duration ÷ interval (24 h at 5 s ≈ 17k lines ≈ a few MB), metrics
  tracker by two snapshots + one float per role. Nothing scales with
  received events.

## Scenario matrix (S1M-21 §7, flag combinations)

Scenarios are flag combinations — there is no `-scenario` preset key. The
local campaign (`scripts/campaign.sh`) drives these exact shapes at the
machine's calibrated scale and writes the evidence into
`docs/testing/s1m-21-loadtest-report.md`; the full-scale (350k / 1M) forms
live in `docs/testing/s1m-21-runbook.md` with the same flags at deployment
scale. `<N>` = calibrated per-run connection cap (see the report's
calibration table; memory budget: N × (server RSS/conn + client RSS/conn)
+ Redis ≤ the campaign's 4 GiB ceiling — measure with `free -h` before
each run).

| §7 scenario | Local flag shape (replayable) | Server config |
| --- | --- | --- |
| 稳态 steady | `-conns <N> -room-size 100 -pub-rate 50 -duration 600 -checkpoint 5s -metrics-addr ...` | single node, redis broker (calibration reuses the 1k vs N points) |
| 节点 kill | `-endpoints proxyA,proxyB -conns 2×<N/2> -ramp 200 -room-size 50 -duration ...` + script kills node A mid-run (`SIGUSR1` anchors) | 2-node cluster, socat front ports as LB stand-in |
| Redis 故障转移 | steady shape + `docker restart` of the campaign Redis container mid-run | 2-node cluster, campaign Redis on port 6390 |
| 滚动发布 | steady shape + `SIGTERM` (drain) to one node mid-run; assert zero 3503 + drain within `drain_window` via `redirects_sent{reason="drain"}` | 2-node cluster |
| 万人房 presence=off（千人等比） | `-conns 1000 -room-size 1000 -ramp 167 -pub-rate 200 -duration 120` | single node, `authorizer.default.presence: false` |
| 万人房 presence=on + presence_batching（千人等比） | same shape; assert `presence_batch_frames` rate ≤ local subscribers × 10/s, self-join 0, join-leave delta 0 | single node, presence on + `presence_batching` block |
| 万人房节点死亡（千人等比） | `-endpoints proxyA,proxyB -room-size 1000 -conns 1000`; kill the node holding room members | 2-node cluster |

WS + gRPC both participate (the matrix above runs WS; the gRPC transport
repeats the steady + kill shapes with a bare `host:port` endpoint).
QUIC/KCP stay out per design §7.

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
