#!/usr/bin/env bash
# campaign.sh — S1M-21 local-scale load-test campaign driver.
#
# Everything about this script is replayable: every scenario is one
# subcommand, every server config is generated from the heredocs below, and
# the whole campaign appends to ONE wall-clock-stamped log (the report's
# .log companion). Fault injections anchor themselves into the timeline with
# `annotate` (SIGUSR1 to the running loadgen + a log line).
#
# Hard guards baked in (spec §3):
#   - Campaign Redis is an ISOLATED docker container on 127.0.0.1:6390
#     (default), no persistence, NEVER the test instance on 6379.
#   - Every stage prints the machine-load snapshot first; a run on a busy
#     machine is the operator's cue to downscale (ML_* env knobs below).
#   - Nothing here runs the 24 h full form: the long-run shape is the
#     bounded `-checkpoint` steady run (see `s1`), documented in the runbook.
#
# Usage:
#   scripts/campaign.sh all            # full local campaign (guard → redis → calibration → s1..s7)
#   scripts/campaign.sh s5             # one scenario
#   scripts/campaign.sh guard          # just the machine snapshot
#
# Knobs (env):
#   ML_CAMPAIGN_DIR   work dir (default /tmp/ml-s1m21-campaign)
#   ML_REDIS_PORT     campaign redis port (default 6390)
#   ML_CAL_CONNS      calibration ladder (default "1000 5000 10000")
#   ML_STEADY_CONNS   steady/campaign fleet size (default 5000; downscale on a busy box)

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
WORKDIR="${ML_CAMPAIGN_DIR:-/tmp/ml-s1m21-campaign}"
REDIS_PORT="${ML_REDIS_PORT:-6390}"
REDIS_NAME="ml-s1m21-redis"
REDIS_IMAGE="redis:7-alpine"
CAL_CONNS="${ML_CAL_CONNS:-1000 5000 10000}"
STEADY_CONNS="${ML_STEADY_CONNS:-5000}"
ADMIN_TOKEN="campaign-admin-token-0123456789abcdef"
HTTP_TOKEN="campaign-http-token-0123456789abcde"

# Ports (all loopback): node-a ws/grpc/http/api 9080/9090/8080/9091,
# node-b 19080/19090/18080/19091, LB stand-in fronts 7000 (→a) / 7001 (→b).
log() { printf '[%s] %s\n' "$(date '+%Y-%m-%dT%H:%M:%S%z')" "$*" | tee -a "$WORKDIR/campaign.log"; }
need() { command -v "$1" >/dev/null || { echo "missing tool: $1" >&2; exit 2; }; }

ensure_workdir() { mkdir -p "$WORKDIR"; }

# ---------------------------------------------------------------- guard ----

guard() {
  ensure_workdir
  {
    echo "== machine guard $(date -Iseconds) =="
    free -h
    echo "-- top CPU processes"
    ps -eo pid,pcpu,pmem,rss,comm --sort=-pcpu | head -8
    echo "-- load average / cpu count"
    cat /proc/loadavg
    nproc
  } | tee -a "$WORKDIR/campaign.log"
}

# --------------------------------------------------------- campaign redis --

redis_up() {
  need docker
  ensure_workdir
  if docker ps --format '{{.Names}}' | grep -qx "$REDIS_NAME"; then
    log "redis: campaign instance already up (port $REDIS_PORT)"
    return 0
  fi
  # Isolation contract: this is NOT the 127.0.0.1:6379 test instance — the
  # campaign never addresses 6379 anywhere in this script.
  docker rm -f "$REDIS_NAME" >/dev/null 2>&1 || true
  docker run -d --rm --name "$REDIS_NAME" -p "127.0.0.1:$REDIS_PORT:6379" \
    "$REDIS_IMAGE" --save '' --appendonly no >/dev/null
  for _ in $(seq 1 30); do
    if redis_ping; then break; fi
    sleep 0.5
  done
  redis_ping || { log "FATAL: campaign redis did not come up"; return 1; }
  log "redis: campaign instance up on 127.0.0.1:$REDIS_PORT (container $REDIS_NAME, no persistence)"
}

redis_down() {
  docker rm -f "$REDIS_NAME" >/dev/null 2>&1 || true
  log "redis: campaign instance removed"
}

redis_ping() { redis_cmd PING >/dev/null 2>&1; }

redis_cmd() {
  docker exec "$REDIS_NAME" redis-cli -p 6379 "$@"
}

# Total processed commands (all cmdstat_* calls summed) — the per-connection
# command-rate denominator for the calibration ladder.
redis_commands_total() {
  redis_cmd INFO commandstats | awk -F'[,:|]' '/^cmdstat_/ {for(i=1;i<=NF;i++) if($i ~ /calls=/){gsub("calls=","",$i); s+=$i}} END {print s+0}'
}

# ---------------------------------------------------------------- builds --

build_bins() {
  ensure_workdir
  log "build: server + loadgen binaries"
  (cd "$REPO_ROOT" && go build -o "$WORKDIR/server" ./cmd/server)
  (cd "$REPO_ROOT" && go build -o "$WORKDIR/loadgen" ./cmd/loadgen)
}

# -------------------------------------------------------- server configs --

write_hmac_key() {
  if [ ! -s "$WORKDIR/cluster-hmac.key" ]; then
    head -c 32 /dev/urandom | base64 > "$WORKDIR/cluster-hmac.key"
  fi
}

# cfg-single-memory <file> — one node, memory broker, presence off.
cfg_single_memory() {
  cat > "$1" <<EOF
server:
  http:
    addr: "127.0.0.1:8080"
    auth_token: "$HTTP_TOKEN"
  api:
    addr: "127.0.0.1:9091"
    auth_tokens:
      - "$ADMIN_TOKEN"
  namespace: "dev"
  authorizer:
    default:
      history: true
      history_size: 200
      presence: false
      recover: true
      survey: false

transport:
  websocket:
    addr: "127.0.0.1:9080"
    path: "/ws"
  grpc:
    addr: "127.0.0.1:9090"

broker:
  type: memory
EOF
}

# cfg-single-redis <file> [presence: on|off] [batching: on|off] — one node,
# campaign redis broker, short drain window.
cfg_single_redis() {
  local file="$1" presence="${2:-off}" batching="${3:-off}"
  if [ "$presence" = "on" ]; then presence="true"; else presence="false"; fi
  if [ "$batching" = "on" ]; then batching=":"; else batching="absent"; fi
  {
    echo "server:"
    echo "  http:"
    echo "    addr: \"127.0.0.1:8080\""
    echo "    auth_token: \"$HTTP_TOKEN\""
    echo "  api:"
    echo "    addr: \"127.0.0.1:9091\""
    echo "    auth_tokens:"
    echo "      - \"$ADMIN_TOKEN\""
    echo "  namespace: \"dev\""
    echo "  shutdown:"
    echo "    drain_window: \"5s\""
    echo "  authorizer:"
    echo "    default:"
    echo "      history: true"
    echo "      history_size: 200"
    echo "      presence: $presence"
    echo "      recover: true"
    echo "      survey: false"
    if [ "$batching" = ":" ]; then
      # An EMPTY block decodes as nil (= OFF, S1M-22: the block's presence is
      # the switch) — spell the documented defaults to actually enable it.
      echo "  presence_batching:"
      echo "    max_delay: \"100ms\""
      echo "    max_events: 64"
      echo "    max_batch_bytes: 16384"
    fi
    cat <<EOF
transport:
  websocket:
    addr: "127.0.0.1:9080"
    path: "/ws"
  grpc:
    addr: "127.0.0.1:9090"

broker:
  type: redis
  redis:
    addr: "127.0.0.1:$REDIS_PORT"
    stream_approximate: true
EOF
  } > "$file"
}

# cfg-cluster-node <file> <node-id> <port-offset 0|10000> — two-node cluster
# member pointing at the campaign redis.
cfg_cluster_node() {
  local file="$1" node="$2" off="$3"
  local ws=$((9080 + off)) grpc=$((9090 + off)) http=$((8080 + off)) api=$((9091 + off))
  cat > "$file" <<EOF
server:
  http:
    addr: "127.0.0.1:$http"
    auth_token: "$HTTP_TOKEN"
  api:
    addr: "127.0.0.1:$api"
    auth_tokens:
      - "$ADMIN_TOKEN"
  namespace: "dev"
  shutdown:
    drain_window: "5s"
  authorizer:
    default:
      history: true
      history_size: 200
      presence: false
      recover: true
      survey: false

transport:
  websocket:
    addr: "127.0.0.1:$ws"
    path: "/ws"
  grpc:
    addr: "127.0.0.1:$grpc"

broker:
  type: redis
  redis:
    addr: "127.0.0.1:$REDIS_PORT"
    stream_approximate: true

cluster:
  enabled: true
  node_id: "$node"
  backend: redis
  hmac_key_file: "$WORKDIR/cluster-hmac.key"
EOF
}

# cfg-cell-node <file> <node-id> <cell-id> <ns> <base 10000|20000> — cell
# routing drill member: two independent processes (memory broker), each with
# the full namespace→cell table; one namespace one cell (ns-a → cell-a,
# ns-b → cell-b). Cell routing installs process-statically, so the drill
# needs no cluster control plane.
cfg_cell_node() {
  local file="$1" node="$2" cell="$3" ns="$4" base="$5"
  # require_auth off: the session namespace is the node's STATIC namespace,
  # so BOTH members announce ns-a statically — a client landing on cell-b
  # resolves ns-a, the table gives ns-a to cell-a → WRONG_CELL redirect.
  ns="ns-a"
  local ws=$((base - 10000 + 9080)) grpc=$((base - 10000 + 9090))
  local http=$((base - 10000 + 8080)) api=$((base - 10000 + 9091))
  cat > "$file" <<EOF
server:
  http:
    addr: "127.0.0.1:$http"
    auth_token: "$HTTP_TOKEN"
  api:
    addr: "127.0.0.1:$api"
    auth_tokens:
      - "$ADMIN_TOKEN"
  namespace: "$ns"
  authorizer:
    default:
      history: true
      presence: false
      recover: true

transport:
  websocket:
    addr: "127.0.0.1:$ws"
    path: "/ws"
  grpc:
    addr: "127.0.0.1:$grpc"

broker:
  type: memory

cluster:
  node_id: "$node"
  cell_id: "$cell"
  cells:
    - cell_id: "cell-a"
      namespaces: ["ns-a"]
      endpoints:
        ws: "127.0.0.1:9080"
        grpc: "127.0.0.1:9090"
    - cell_id: "cell-b"
      namespaces: ["ns-b"]
      endpoints:
        ws: "127.0.0.1:19080"
        grpc: "127.0.0.1:19090"
EOF
}

# ------------------------------------------------------------ processes --

wait_ports_free() { # before starting nodes: every campaign port must be free
  # OR held by one of THIS campaign's tracked live pids (the first node of a
  # two-node scenario legitimately holds its ports while the second starts).
  # A listener owned by an untracked process is a leftover from a previous
  # stage — its drain lagged or its stage crashed; wait, then fail loudly.
  local tracked holders stale holder
  tracked=$(cat "$WORKDIR"/*.pid 2>/dev/null | tr '\n' ' ')
  for _ in $(seq 1 60); do
    stale=0
    holders=$(ss -ltnp 2>/dev/null | grep -E ':(8080|9080|9090|9091|18080|19080|19090|19091|7000|7001|7010|7011|28080|29080|29090|29091)\b' | grep -oE 'pid=[0-9]+' | cut -d= -f2 | sort -u)
    for holder in $holders; do
      printf '%s' "$tracked" | grep -qw "$holder" || stale=1
    done
    [ "$stale" -eq 0 ] && return 0
    sleep 0.5
  done
  log "FATAL: campaign ports held by untracked process(es) — leftover from a previous stage"
  ss -ltnp 2>/dev/null | grep -E ':(8080|9080|9090|9091|18080|19080|19090|19091)\b' | tee -a "$WORKDIR/campaign.log"
  return 1
}

server_up() { # server_up <name> <cfgfile>
  local name="$1" cfg="$2"
  wait_ports_free || return 1
  nohup "$WORKDIR/server" --config "$cfg" > "$WORKDIR/$name.out" 2>&1 &
  echo $! > "$WORKDIR/$name.pid"
  local http_addr
  http_addr=$(awk '/addr:/{print $2}' "$cfg" | head -1 | tr -d '"')
  for _ in $(seq 1 60); do
    if curl -fsS "http://$http_addr/health" >/dev/null 2>&1; then
      # Bind-crash guard: the /health answer may come from a leftover node
      # on the same admin port (S2 first attempt lost exactly this race —
      # the new process died on bind while the old one answered health).
      local pid; pid=$(cat "$WORKDIR/$name.pid")
      if ! kill -0 "$pid" 2>/dev/null; then
        log "FATAL: $name process died during startup (bind conflict?); tail:"
        tail -3 "$WORKDIR/$name.out" | tee -a "$WORKDIR/campaign.log"
        rm -f "$WORKDIR/$name.pid"
        return 1
      fi
      sleep 1
      if ! kill -0 "$pid" 2>/dev/null; then
        log "FATAL: $name died right after health passed (bind conflict with a draining node); tail:"
        tail -3 "$WORKDIR/$name.out" | tee -a "$WORKDIR/campaign.log"
        rm -f "$WORKDIR/$name.pid"
        return 1
      fi
      log "server: $name up (pid $pid, cfg $cfg)"
      return 0
    fi
    sleep 0.5
  done
  log "FATAL: $name failed to become healthy; tail:"
  tail -5 "$WORKDIR/$name.out" | tee -a "$WORKDIR/campaign.log"
  return 1
}

server_down() { # server_down <name> — graceful SIGTERM (drain path)
  local name="$1"
  if [ -f "$WORKDIR/$name.pid" ]; then
    local pid; pid=$(cat "$WORKDIR/$name.pid")
    if kill -0 "$pid" 2>/dev/null; then
      log "server: SIGTERM $name (pid $pid) — drain sequence starts"
      kill -TERM "$pid"
      for _ in $(seq 1 80); do kill -0 "$pid" 2>/dev/null || break; sleep 0.5; done
      kill -0 "$pid" 2>/dev/null && { log "server: $name still alive, SIGKILL"; kill -KILL "$pid" || true; }
      log "server: $name exited"
    fi
    rm -f "$WORKDIR/$name.pid"
  fi
}

kill_node() { # kill_node <name> — abrupt SIGKILL (the node-death scenario)
  local name="$1"
  local pid; pid=$(cat "$WORKDIR/$name.pid")
  log "FAULT: SIGKILL $name (pid $pid)"
  annotate "$name killed (SIGKILL)"
  kill -KILL "$pid"
  rm -f "$WORKDIR/$name.pid"
}

front_up() { # front_up <front-port> <target-port> — socat LB stand-in
  nohup socat TCP-LISTEN:$1,reuseaddr,fork TCP:127.0.0.1:$2 > /dev/null 2>&1 &
  echo $! > "$WORKDIR/front-$1.pid"
  log "front: 127.0.0.1:$1 -> 127.0.0.1:$2 (pid $(cat "$WORKDIR/front-$1.pid"))"
}

front_repoint() { # front_repoint <front-port> <new-target-port> — LB re-steer
  local front="$1" target="$2"
  local pid; pid=$(cat "$WORKDIR/front-$front.pid")
  kill "$pid" 2>/dev/null || true
  sleep 0.3
  nohup socat TCP-LISTEN:$front,reuseaddr,fork TCP:127.0.0.1:$target > /dev/null 2>&1 &
  echo $! > "$WORKDIR/front-$front.pid"
  annotate "front $front repointed to $target"
  log "front: 127.0.0.1:$front repointed -> 127.0.0.1:$target"
}

front_down() {
  local front="$1"
  if [ -f "$WORKDIR/front-$front.pid" ]; then
    kill "$(cat "$WORKDIR/front-$front.pid")" 2>/dev/null || true
    rm -f "$WORKDIR/front-$front.pid"
  fi
}

fronts_down() { front_down 7000; front_down 7001; }

cleanup_all() {
  for f in "$WORKDIR"/*.pid; do
    [ -f "$f" ] || continue
    kill -KILL "$(cat "$f")" 2>/dev/null || true
    rm -f "$f"
  done
  redis_down || true
  log "cleanup: all campaign processes and the campaign redis removed"
}

# ------------------------------------------------------- observation ------

annotate() { # annotate <label> — timeline anchor (log + SIGUSR1 to loadgens)
  local label="$1"
  log "ANNOTATE: $label"
  for f in "$WORKDIR"/loadgen-*.pid; do
    [ -f "$f" ] || continue
    kill -USR1 "$(cat "$f")" 2>/dev/null || true
  done
}

rss_start() { # rss_start <tag> <pid...> — background RSS sampler
  local tag="$1"; shift
  (
    while :; do
      line="$(date '+%H:%M:%S')"
      for pid in "$@"; do
        if [ -r "/proc/$pid/status" ]; then
          line="$line $pid:$(awk '/VmRSS/{print $2}' "/proc/$pid/status" 2>/dev/null)"
        fi
      done
      echo "$line" >> "$WORKDIR/rss-$tag.log"
      sleep 2
    done
  ) &
  echo $! > "$WORKDIR/rss-$tag.pid"
}

rss_stop() {
  local tag="$1"
  if [ -f "$WORKDIR/rss-$tag.pid" ]; then
    kill "$(cat "$WORKDIR/rss-$tag.pid")" 2>/dev/null || true
    rm -f "$WORKDIR/rss-$tag.pid"
  fi
  if [ -f "$WORKDIR/rss-$tag.log" ]; then
    log "rss[$tag]: peak/final KB per pid:"
    awk '{for(i=2;i<=NF;i++){split($i,a,":"); if(a[2]>peak[a[1]])peak[a[1]]=a[2]; last[a[1]]=a[2]}} END{for(p in peak) printf "  pid %s peak %s KB final %s KB\n",p,peak[p],last[p]}' \
      "$WORKDIR/rss-$tag.log" | tee -a "$WORKDIR/campaign.log"
  fi
}

scrape() { # scrape <http-addr> <tag> — raw /metrics copy for the report
  curl -fsS -H "Authorization: Bearer $HTTP_TOKEN" "http://$1/metrics" \
    > "$WORKDIR/metrics-$2.txt" 2>/dev/null || true
}

# ------------------------------------------------------------- loadgen ---

run_loadgen() { # run_loadgen <tag> <extra flags...>
  local tag="$1"; shift
  log "loadgen[$tag]: $WORKDIR/loadgen $*"
  "$WORKDIR/loadgen" "$@" > "$WORKDIR/loadgen-$tag.stdout" 2>&1 &
  echo $! > "$WORKDIR/loadgen-$tag.pid"
}

wait_loadgen() { # wait_loadgen <tag> <expected-seconds> — bounded wait, then report tail
  local tag="$1" secs="$2"
  local pid; pid=$(cat "$WORKDIR/loadgen-$tag.pid")
  local waited=0
  while kill -0 "$pid" 2>/dev/null && [ "$waited" -lt $((secs + 60)) ]; do
    sleep 2; waited=$((waited + 2))
  done
  if kill -0 "$pid" 2>/dev/null; then
    log "loadgen[$tag]: still running past the window, stopping"
    kill -TERM "$pid" 2>/dev/null || true
    sleep 5
    kill -KILL "$pid" 2>/dev/null || true
  fi
  rm -f "$WORKDIR/loadgen-$tag.pid"
  log "loadgen[$tag]: text report:"
  tail -n +1 "$WORKDIR/loadgen-$tag.stdout" | tee -a "$WORKDIR/campaign.log" | tail -12
}

# ------------------------------------------------------------ calibration

calibration() { # 1k → 5k → 10k ladder (spec §2c); per-stage: server RSS,
  # loadgen RSS, redis command rate over the steady window, fanout ratio.
  for N in $CAL_CONNS; do
    log "== calibration ladder N=$N (redis broker) =="
    guard
    redis_up
    cfg_single_redis "$WORKDIR/cal-node.yaml" off off
    server_up "cal-node" "$WORKDIR/cal-node.yaml"
    scrape "127.0.0.1:8080" "cal-$N-t0"
    local cmd0; cmd0=$(redis_commands_total)
    run_loadgen "cal-$N" -endpoint ws://127.0.0.1:9080/ws -conns "$N" -ramp 200 \
      -room-size 100 -pub-rate 50 -duration 120s -checkpoint 10s \
      -metrics-addr 127.0.0.1:8080 -metrics-token "$HTTP_TOKEN" -namespace dev -json
    rss_start "cal-$N" "$(cat "$WORKDIR/cal-node.pid")" "$(cat "$WORKDIR/loadgen-cal-$N.pid")"
    # Steady-window scrape: the fleet is fully connected by now (ramp 200/s
    # <= 50s), so mid->t1 carries the clean fanout ratio without the
    # connect-phase shortfall.
    sleep 60
    scrape "127.0.0.1:8080" "cal-$N-mid"
    wait_loadgen "cal-$N" 70
    scrape "127.0.0.1:8080" "cal-$N-t1"
    local cmd1; cmd1=$(redis_commands_total)
    local cmdrate="n/a"
    if [ -n "$cmd0" ] && [ -n "$cmd1" ] && [ "$cmd1" -gt "$cmd0" ] 2>/dev/null; then
      cmdrate=$(python3 -c "print(round(($cmd1-$cmd0)/120,1))")
    fi
    log "calibration[$N]: redis commands total $cmd0 -> $cmd1 (rate ~$cmdrate/s over the 120s steady window)"
    # Fanout ratio from the steady-window metric snapshots (mid -> t1).
    fanout_ratio "cal-$N" "$N"
    rss_stop "cal-$N"
    server_down "cal-node"
    log "== calibration ladder N=$N done =="
  done
}

fanout_ratio() {
  local tag="$1" conns="$2"
  local pub0 pub1 del0 del1
  pub0=$(grep '^messageloop_messages_published_total' "$WORKDIR/metrics-$tag-mid.txt" 2>/dev/null | awk '{print $2}')
  pub1=$(grep '^messageloop_messages_published_total' "$WORKDIR/metrics-$tag-t1.txt" 2>/dev/null | awk '{print $2}')
  del0=$(grep '^messageloop_messages_delivered_total' "$WORKDIR/metrics-$tag-mid.txt" 2>/dev/null | awk '{print $2}')
  del1=$(grep '^messageloop_messages_delivered_total' "$WORKDIR/metrics-$tag-t1.txt" 2>/dev/null | awk '{print $2}')
  if [ -n "$pub0" ] && [ -n "$pub1" ] && [ -n "$del0" ] && [ -n "$del1" ]; then
    python3 -c "
pub=$pub1-$pub0; delivered=$del1-$del0
ratio = delivered/pub if pub else 0
print(f'fanout[$tag]: published {pub:.0f} delivered {delivered:.0f} ratio {ratio:.1f} (rooms of $conns conns / room-size 100)')
" | tee -a "$WORKDIR/campaign.log"
  fi
}

cal_floor() { # M2 gate probe: pure connection soak (pub 0) at two scales —
  # the Redis command floor must be ~flat in the connection count (lease has
  # no TTL, so there is no per-session renewal traffic).
  for N in ${ML_FLOOR_CONNS:-1000 10000}; do
    log "== command floor probe N=$N (redis broker, pub 0, 90s) =="
    guard
    redis_up
    cfg_single_redis "$WORKDIR/floor-node.yaml" off off
    server_up "floor-node" "$WORKDIR/floor-node.yaml"
    local cmd0; cmd0=$(redis_commands_total)
    run_loadgen "floor-$N" -endpoint ws://127.0.0.1:9080/ws -conns "$N" -ramp 500       -room-size 100 -pub-rate 0 -duration 90s -checkpoint 15s       -metrics-addr 127.0.0.1:8080 -metrics-token "$HTTP_TOKEN" -json
    local lpid; lpid=$(cat "$WORKDIR/loadgen-floor-$N.pid")
    rss_start "floor-$N" "$(cat "$WORKDIR/floor-node.pid")" "$lpid"
    wait_loadgen "floor-$N" 100
    rss_stop "floor-$N"
    local cmd1; cmd1=$(redis_commands_total)
    if [ -n "$cmd0" ] && [ -n "$cmd1" ] && [ "$cmd1" -gt "$cmd0" ] 2>/dev/null; then
      python3 -c "print(f'floor[$N]: redis commands {$cmd1-$cmd0} over ~92s -> rate {round(($cmd1-$cmd0)/92,2)}/s (pub 0; connect burst + node heartbeat only)')" | tee -a "$WORKDIR/campaign.log"
    fi
    server_down "floor-node"
    log "== command floor probe N=$N done =="
  done
}

# ------------------------------------------------------------- scenarios --

s1_steady() { # 稳态: steady fleet, redis broker; assertions: zero gaps, no
  # 3512, redis command rate flat vs connections (ladder contrast).
  log "== scenario 1: steady (conns $STEADY_CONNS, redis broker, WS) =="
  guard
  redis_up
  cfg_single_redis "$WORKDIR/s1-node.yaml" off off
  server_up "s1-node" "$WORKDIR/s1-node.yaml"
  rss_start "s1" "$(cat "$WORKDIR/s1-node.pid")"
  run_loadgen "s1" -endpoint ws://127.0.0.1:9080/ws -conns "$STEADY_CONNS" -ramp 200 \
    -room-size 100 -pub-rate 50 -duration 600s -checkpoint 10s \
    -metrics-addr 127.0.0.1:8080 -metrics-token "$HTTP_TOKEN" -json
  wait_loadgen "s1" 620
  rss_stop "s1"
  server_down "s1-node"
  log "== scenario 1 done =="
}

s1_grpc() { # steady over client gRPC (transport double-cover)
  log "== scenario 1b: steady gRPC (conns 1000) =="
  guard
  redis_up
  cfg_single_redis "$WORKDIR/s1g-node.yaml" off off
  server_up "s1g-node" "$WORKDIR/s1g-node.yaml"
  run_loadgen "s1g" -endpoint 127.0.0.1:9090 -conns 1000 -ramp 200 \
    -room-size 100 -pub-rate 50 -duration 120s -checkpoint 10s \
    -metrics-addr 127.0.0.1:8080 -metrics-token "$HTTP_TOKEN" -json
  wait_loadgen "s1g" 140
  server_down "s1g-node"
  log "== scenario 1b done =="
}

s2_node_kill() { # 节点 kill: two-node cluster behind the socat fronts; kill
  # node-a mid-run, re-steer front 7000 -> node-b; assert resume p99 and no
  # 3515 cascade.
  log "== scenario 2: node kill (2-node cluster, conns 2x1000) =="
  guard
  redis_up; write_hmac_key
  cfg_cluster_node "$WORKDIR/s2-a.yaml" campaign-a 0
  cfg_cluster_node "$WORKDIR/s2-b.yaml" campaign-b 10000
  server_up "s2-a" "$WORKDIR/s2-a.yaml"
  server_up "s2-b" "$WORKDIR/s2-b.yaml"
  front_up 7000 9080
  front_up 7001 19080
  local cmd0; cmd0=$(redis_commands_total)
  run_loadgen "s2" -endpoints ws://127.0.0.1:7000/ws,ws://127.0.0.1:7001/ws \
    -conns 2000 -ramp 200 -room-size 50 -pub-rate 40 -duration 150s -checkpoint 10s \
    -metrics-addr 127.0.0.1:18080 -metrics-token "$HTTP_TOKEN" -json
  sleep 60
  local cmd1; cmd1=$(redis_commands_total)
  python3 -c "print(f'cluster-cmd[s2 steady window @2k conns]: {round(($cmd1-$cmd0)/60,1)} redis commands/s (cluster control plane + pub 40/s)')" | tee -a "$WORKDIR/campaign.log"
  annotate "killing node-a in 1s"
  sleep 1
  kill_node "s2-a"
  sleep 2
  front_repoint 7000 19080
  wait_loadgen "s2" 90
  scrape "127.0.0.1:18080" "s2-final"
  fronts_down
  server_down "s2-b"
  log "== scenario 2 done =="
}

s2_grpc() { # node kill over gRPC (bare host:port endpoints)
  log "== scenario 2b: node kill gRPC (conns 2x500) =="
  guard
  redis_up; write_hmac_key
  cfg_cluster_node "$WORKDIR/s2g-a.yaml" campaign-ga 0
  cfg_cluster_node "$WORKDIR/s2g-b.yaml" campaign-gb 10000
  server_up "s2g-a" "$WORKDIR/s2g-a.yaml"
  server_up "s2g-b" "$WORKDIR/s2g-b.yaml"
  front_up 7010 9090
  front_up 7011 19090
  run_loadgen "s2g" -endpoints 127.0.0.1:7010,127.0.0.1:7011 \
    -conns 1000 -ramp 200 -room-size 50 -pub-rate 20 -duration 120s -checkpoint 10s -json
  sleep 50
  kill_node "s2g-a"
  sleep 2
  front_repoint 7010 19090
  wait_loadgen "s2g" 60
  fronts_down
  server_down "s2g-b"
  log "== scenario 2b done =="
}

s3_redis_failover() { # Redis 故障转移: docker restart of the campaign redis
  # mid-run; assert no mass 3502/3513 and full reconnection after recovery.
  log "== scenario 3: redis failover (2-node cluster, conns 2x1000) =="
  guard
  redis_up; write_hmac_key
  cfg_cluster_node "$WORKDIR/s3-a.yaml" campaign-ra 0
  cfg_cluster_node "$WORKDIR/s3-b.yaml" campaign-rb 10000
  server_up "s3-a" "$WORKDIR/s3-a.yaml"
  server_up "s3-b" "$WORKDIR/s3-b.yaml"
  front_up 7000 9080
  front_up 7001 19080
  run_loadgen "s3" -endpoints ws://127.0.0.1:7000/ws,ws://127.0.0.1:7001/ws \
    -conns 2000 -ramp 200 -room-size 50 -pub-rate 40 -duration 150s -checkpoint 10s \
    -metrics-addr 127.0.0.1:18080 -metrics-token "$HTTP_TOKEN" -json
  sleep 60
  log "FAULT: docker restart $REDIS_NAME (campaign redis, expect ~1-3s downtime)"
  annotate "redis restart begins"
  docker restart "$REDIS_NAME" >/dev/null
  annotate "redis restart returned"
  wait_loadgen "s3" 80
  scrape "127.0.0.1:18080" "s3-final"
  log "redis[orphan-check]: orphan_sessions reading: $(grep -E '^messageloop_cluster_orphan_sessions' "$WORKDIR/metrics-s3-final.txt" || echo 'metric absent')"
  fronts_down
  server_down "s3-a"; server_down "s3-b"
  log "== scenario 3 done =="
}

s4_rolling_release() { # 滚动发布: SIGTERM (drain) node-a mid-run; assert
  # zero 3503, drain redirect count, drain_window compliance.
  log "== scenario 4: rolling release / drain (2-node cluster, conns 2x1000) =="
  guard
  redis_up; write_hmac_key
  cfg_cluster_node "$WORKDIR/s4-a.yaml" campaign-da 0
  cfg_cluster_node "$WORKDIR/s4-b.yaml" campaign-db 10000
  server_up "s4-a" "$WORKDIR/s4-a.yaml"
  server_up "s4-b" "$WORKDIR/s4-b.yaml"
  front_up 7000 9080
  front_up 7001 19080
  run_loadgen "s4" -endpoints ws://127.0.0.1:7000/ws,ws://127.0.0.1:7001/ws \
    -conns 2000 -ramp 200 -room-size 50 -pub-rate 40 -duration 150s -checkpoint 10s \
    -metrics-addr 127.0.0.1:18080 -metrics-token "$HTTP_TOKEN" -json
  sleep 60
  # Drain observation: SIGTERM starts the sequence; the draining node's
  # redirects_sent{reason=drain} increments right after the per-session
  # Redirect+3516 pass, then the process waits drain_window+grace and exits
  # — so scrape node-a in a tight loop until it is gone.
  local apid; apid=$(cat "$WORKDIR/s4-a.pid")
  log "server: SIGTERM node-a (pid $apid) — drain sequence starts"
  annotate "drain trigger (SIGTERM node-a)"
  kill -TERM "$apid"
  local i=0
  while kill -0 "$apid" 2>/dev/null && [ "$i" -lt 60 ]; do
    scrape "127.0.0.1:8080" "s4-draining"
    sleep 0.5; i=$((i + 1))
  done
  cp "$WORKDIR/metrics-s4-draining.txt" "$WORKDIR/metrics-s4-drainA.txt" 2>/dev/null || true
  while kill -0 "$apid" 2>/dev/null; do sleep 0.5; done
  log "server: node-a exited after drain"
  rm -f "$WORKDIR/s4-a.pid"
  sleep 2
  front_repoint 7000 19080
  wait_loadgen "s4" 80
  scrape "127.0.0.1:18080" "s4-final"
  log "drain[readings]: node-a redirects_sent during drain: $(grep -E '^messageloop_redirects_sent_total' "$WORKDIR/metrics-s4-drainA.txt" 2>/dev/null || echo 'none')"
  log "drain[readings]: node-b final: $(grep -E '^messageloop_(redirects_sent_total|cluster_orphan_sessions)' "$WORKDIR/metrics-s4-final.txt" 2>/dev/null | tr '\n' ' ')"
  fronts_down
  server_down "s4-b"
  log "== scenario 4 done =="
}

s5_room_presence_off() { # 万人房 presence=off（千人等比）: 1k conns, one
  # room, 200 msg/s, 6s flood; assert delivery rate + zero cascade.
  log "== scenario 5: thousand-seat room, presence OFF (conns 1000, 200 msg/s) =="
  guard
  cfg_single_memory "$WORKDIR/s5-node.yaml"
  server_up "s5-node" "$WORKDIR/s5-node.yaml"
  rss_start "s5" "$(cat "$WORKDIR/s5-node.pid")"
  run_loadgen "s5" -endpoint ws://127.0.0.1:9080/ws -conns 1000 -ramp 167 \
    -room-size 1000 -pub-rate 200 -duration 120s -checkpoint 5s \
    -metrics-addr 127.0.0.1:8080 -metrics-token "$HTTP_TOKEN" -json
  wait_loadgen "s5" 140
  rss_stop "s5"
  server_down "s5-node"
  log "== scenario 5 done =="
}

s6_room_presence_batching() { # 万人房 presence=on + batching（千人等比）:
  # flood 1k joins in 6s into one presence+batching room on the campaign
  # redis (so the post-run presence-key scan proves the zero-orphan face).
  log "== scenario 6: thousand-seat room, presence ON + batching (conns 1000) =="
  guard
  redis_up
  cfg_single_redis "$WORKDIR/s6-node.yaml" on on
  server_up "s6-node" "$WORKDIR/s6-node.yaml"
  scrape "127.0.0.1:8080" "s6-t0"
  run_loadgen "s6" -endpoint ws://127.0.0.1:9080/ws -conns 1000 -ramp 167 \
    -room-size 1000 -pub-rate 50 -duration 120s -checkpoint 5s \
    -metrics-addr 127.0.0.1:8080 -metrics-token "$HTTP_TOKEN" -json
  sleep 8
  log "presence[mid-run occupancy check]: $(presence_scan_count) presence keys while fleet connected"
  wait_loadgen "s6" 140
  scrape "127.0.0.1:8080" "s6-t1"
  sleep 2
  log "presence[orphan check]: presence keys after teardown: $(presence_scan_count) (expect 0)"
  server_down "s6-node"
  log "== scenario 6 done =="
}

presence_scan_count() {
  redis_cmd --scan --pattern 'ml:*presence:*' 2>/dev/null | wc -l | tr -d ' '
}

s7_room_node_death() { # 万人房节点死亡（千人等比）: one room spanning both
  # nodes; kill the node holding half the members; assert resume p99 and the
  # replay flood inside the recovery budget.
  log "== scenario 7: room-node death (2-node cluster, conns 1000, room 1000) =="
  guard
  redis_up; write_hmac_key
  cfg_cluster_node "$WORKDIR/s7-a.yaml" campaign-sa 0
  cfg_cluster_node "$WORKDIR/s7-b.yaml" campaign-sb 10000
  server_up "s7-a" "$WORKDIR/s7-a.yaml"
  server_up "s7-b" "$WORKDIR/s7-b.yaml"
  front_up 7000 9080
  front_up 7001 19080
  scrape "127.0.0.1:18080" "s7-t0"
  run_loadgen "s7" -endpoints ws://127.0.0.1:7000/ws,ws://127.0.0.1:7001/ws \
    -conns 1000 -ramp 200 -room-size 1000 -pub-rate 20 -duration 150s -checkpoint 10s \
    -metrics-addr 127.0.0.1:18080 -metrics-token "$HTTP_TOKEN" -json
  sleep 55
  kill_node "s7-a"
  sleep 2
  front_repoint 7000 19080
  wait_loadgen "s7" 90
  scrape "127.0.0.1:18080" "s7-t1"
  log "replay[readings]: recovery counters t0/t1:"
  grep -E '^messageloop_recovery_(total|publications_(count|sum))' "$WORKDIR/metrics-s7-t0.txt" | sed 's/^/  t0 /' | tee -a "$WORKDIR/campaign.log" || true
  grep -E '^messageloop_recovery_(total|publications_(count|sum))' "$WORKDIR/metrics-s7-t1.txt" | sed 's/^/  t1 /' | tee -a "$WORKDIR/campaign.log" || true
  fronts_down
  server_down "s7-b"
  log "== scenario 7 done =="
}

cells_drill() { # M5 mini-drill (optional): two cell members; a namespace-a
  # fleet dialing the cell-b node must be redirected WRONG_CELL back to
  # cell-a and establish there.
  log "== optional: cross-cell redirect drill (conns 20) =="
  cfg_cell_node "$WORKDIR/cell-a.yaml" cell-node-a cell-a ns-a 10000
  cfg_cell_node "$WORKDIR/cell-b.yaml" cell-node-b cell-b ns-b 20000
  server_up "cell-a" "$WORKDIR/cell-a.yaml"
  server_up "cell-b" "$WORKDIR/cell-b.yaml"
  run_loadgen "cells" -endpoint ws://127.0.0.1:19080/ws -conns 20 -room-size 10 \
    -duration 20s -namespace ns-a -json
  wait_loadgen "cells" 30
  scrape "127.0.0.1:18080" "cells"
  log "cells[readings]: cell-b redirects_sent: $(grep -E '^messageloop_redirects_sent_total' "$WORKDIR/metrics-cells.txt" || echo none)"
  server_down "cell-a"; server_down "cell-b"
  log "== optional cells drill done =="
}

# ------------------------------------------------------------------- all --

all() {
  guard
  build_bins
  redis_up
  calibration
  s1_steady
  s1_grpc
  s2_node_kill
  s2_grpc
  s3_redis_failover
  s4_rolling_release
  s5_room_presence_off
  s6_room_presence_batching
  s7_room_node_death
  log "== campaign complete =="
}

case "${1:-help}" in
  guard) guard ;;
  redis-up) redis_up ;;
  redis-down) redis_down ;;
  build) build_bins ;;
  calibration) build_bins; calibration ;;
  floor) build_bins; cal_floor ;;
  s1) build_bins; s1_steady ;;
  s1-grpc) build_bins; s1_grpc ;;
  s2) build_bins; s2_node_kill ;;
  s2-grpc) build_bins; s2_grpc ;;
  s3) build_bins; s3_redis_failover ;;
  s4) build_bins; s4_rolling_release ;;
  s5) build_bins; s5_room_presence_off ;;
  s6) build_bins; s6_room_presence_batching ;;
  s7) build_bins; s7_room_node_death ;;
  cells) build_bins; cells_drill ;;
  cleanup) cleanup_all ;;
  all) all ;;
  *) echo "usage: campaign.sh {all|guard|build|redis-up|redis-down|calibration|floor|s1|s1-grpc|s2|s2-grpc|s3|s4|s5|s6|s7|cells|cleanup}"; exit 2 ;;
esac
