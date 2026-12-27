// Command loadgen is the MessageLoop load generator: a WebSocket / gRPC
// client fleet that soaks a server (or cluster) with connections,
// subscriptions, publications and churn, and reports disconnect codes,
// reconnects, resume latency, end-to-end latency and per-channel sequence
// gaps. It is the harness behind the §7 scenario matrix of the
// million-connection cluster design (S1M-08 consumes its -json reports).
//
// Channel model (spec s1m-07 §2.3): R = ceil(conns / room_size) rooms; every
// connection subscribes its room channel (room_size members share the
// broadcast pressure) and, with -sub-per-conn > 1, additional exclusive
// channels that carry subscription state and resume cost but no publish
// traffic. Publishes go only to room channels at the configured total rate.
//
// Usage: go run ./cmd/loadgen -endpoint ws://127.0.0.1:9080/ws -conns 100
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"math/rand"
	"net/url"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"

	"github.com/deeplooplabs/messageloop/pkg/topics"
	serverv2 "github.com/deeplooplabs/messageloop/protocol/genproto/messageloop/server/v2"
	messageloopgo "github.com/deeplooplabs/messageloop/sdks/go"
)

const (
	// churnDisconnectCode is a non-terminal, resumable disconnect: 3400 lets
	// the SDK auto-reconnect and exercise the resume path (3515/3516 would
	// bend the timing with retry_after, 3500 would refuse the resume).
	churnDisconnectCode   = 3400
	churnDisconnectReason = "loadgen churn"
	// churnInterval is the disconnect/reconnect cadence: every minute a
	// round(churn% × live connections) sample is kicked (spec §2.4).
	churnInterval = time.Minute
	// reconnectQuiesceWindow bounds the shutdown wait for in-flight
	// reconnects before the report is rendered (spec §2.5).
	reconnectQuiesceWindow = 10 * time.Second
	// dialTimeout bounds each SDK Connect (and the initial dial it covers).
	dialTimeout = 10 * time.Second
	// maxDialConcurrency bounds the "connect everything at once" ramp
	// (-ramp 0) so a 50k-connection soak does not open 50k dials in a
	// single unbounded burst.
	maxDialConcurrency = 256
	// publishTickInterval is the base period of the publish loop; rates
	// above 1000/s publish perTick messages per tick instead of ticking
	// faster than timers reliably fire.
	publishTickInterval = time.Millisecond
	// metricsScrapeInterval is the fixed period of the -metrics-addr admin
	// scrape (spec §2a: the scrape face keeps the flag count at the address
	// only; the interval is a documented constant because every §7 assertion
	// rate is derived per interval and must be identical across scenarios).
	metricsScrapeInterval = 5 * time.Second
	// metadata keys the SDK stamps on received messages (message.go).
	offsetMetadataKey  = "offset"
	channelMetadataKey = "channel"
)

// config is the parsed -flag set (spec s1m-07 §2.2 plus the S1M-21 keys).
type config struct {
	endpoint        string
	endpointList    []string
	conns           int
	ramp            float64 // connections per second; 0 = connect everything at once
	subPerConn      int
	pubRate         float64 // total publications per second; 0 = pure connection soak
	roomSize        int
	churn           float64 // percent of live connections kicked per minute
	duration        time.Duration
	adminAddr       string
	adminToken      string
	token           string
	namespace       string
	endpointListRaw string
	metricsAddr     string
	metricsToken    string
	checkpoint      time.Duration
	jsonOut         bool
}

// transportKind classifies the endpoint exactly like the SDK's addrScheme:
// a URL with a ws/wss scheme (http/https accepted as aliases) is WebSocket;
// a bare host:port — the form gRPC addresses use — and an explicit grpc://
// are gRPC. QUIC/KCP do not participate in loadgen (design §7: they share
// the Session/Hub/broker path and stay behind WS/gRPC in the scenarios).
func transportKind(endpoint string) string {
	if !strings.Contains(endpoint, "://") {
		return "grpc"
	}
	u, err := url.Parse(endpoint)
	if err != nil {
		return ""
	}
	switch strings.ToLower(u.Scheme) {
	case "ws", "wss", "http", "https":
		return "ws"
	case "grpc":
		return "grpc"
	default:
		return ""
	}
}

// parseFlags parses args into a config, applying the §2.2 defaults and the
// cross-flag validation (churn requires the Server API address).
func parseFlags(args []string) (config, error) {
	fs := flag.NewFlagSet("loadgen", flag.ContinueOnError)
	var cfg config
	fs.StringVar(&cfg.endpoint, "endpoint", "ws://127.0.0.1:9080/ws", "client endpoint: ws://host/ws, or a bare host:port for client gRPC")
	fs.IntVar(&cfg.conns, "conns", 100, "total connections to hold")
	fs.Float64Var(&cfg.ramp, "ramp", 0, "connections per second; 0 connects everything at once")
	fs.IntVar(&cfg.subPerConn, "sub-per-conn", 1, "subscriptions per connection (1 room + n-1 exclusive channels)")
	fs.Float64Var(&cfg.pubRate, "pub-rate", 0, "total publications per second across rooms; 0 = pure connection soak")
	fs.IntVar(&cfg.roomSize, "room-size", 10000, "subscribers per room channel")
	fs.Float64Var(&cfg.churn, "churn", 0, "percent of live connections disconnected and reconnected per minute")
	fs.DurationVar(&cfg.duration, "duration", 60*time.Second, "run duration before the report is rendered")
	fs.StringVar(&cfg.adminAddr, "admin-addr", "", "Server API gRPC address (server.api.addr); required for churn")
	fs.StringVar(&cfg.adminToken, "admin-token", "", "Server API bearer token (server.api.auth_tokens)")
	fs.StringVar(&cfg.token, "token", "", "client auth token (require_auth deployments)")
	fs.StringVar(&cfg.namespace, "namespace", "dev", "session namespace: channels are <namespace>:loadgen.room.<r>")
	fs.StringVar(&cfg.endpointListRaw, "endpoints", "", "comma-separated client endpoint list; connection i dials list[i mod n] (cluster fleets). Every entry must classify as the same transport. Empty = -endpoint only")
	fs.StringVar(&cfg.metricsAddr, "metrics-addr", "", "admin HTTP address (server.http.addr) scraped every 5s for the server-side assertion readings; empty disables scraping")
	fs.StringVar(&cfg.metricsToken, "metrics-token", "", "admin HTTP bearer token (server.http.auth_token)")
	fs.DurationVar(&cfg.checkpoint, "checkpoint", 0, "emit one progressive JSON snapshot line every interval (long-run anti-loss floor); 0 disables")
	fs.BoolVar(&cfg.jsonOut, "json", false, "print a single-line JSON report instead of human-readable text")

	if err := fs.Parse(args); err != nil {
		return cfg, err
	}
	if cfg.conns < 1 {
		return cfg, fmt.Errorf("-conns must be >= 1")
	}
	if cfg.roomSize < 1 {
		return cfg, fmt.Errorf("-room-size must be >= 1")
	}
	if cfg.subPerConn < 1 {
		return cfg, fmt.Errorf("-sub-per-conn must be >= 1")
	}
	if cfg.ramp < 0 {
		return cfg, fmt.Errorf("-ramp must be >= 0")
	}
	if cfg.pubRate < 0 {
		return cfg, fmt.Errorf("-pub-rate must be >= 0")
	}
	if cfg.churn < 0 || cfg.churn > 100 {
		return cfg, fmt.Errorf("-churn must be a percentage in [0, 100]")
	}
	if cfg.duration <= 0 {
		return cfg, fmt.Errorf("-duration must be > 0")
	}
	if cfg.churn > 0 && cfg.adminAddr == "" {
		return cfg, fmt.Errorf("-churn requires -admin-addr (Server API address used to kick sessions)")
	}
	if topics.ValidateNamespace(cfg.namespace) != nil {
		return cfg, fmt.Errorf("-namespace %q is not a valid namespace identifier", cfg.namespace)
	}
	if transportKind(cfg.endpoint) == "" {
		return cfg, fmt.Errorf("-endpoint %q is not classifiable as ws or gRPC (bare host:port means gRPC)", cfg.endpoint)
	}
	if strings.TrimSpace(cfg.endpointListRaw) != "" {
		// A -endpoints list without an explicit -endpoint must not keep the
		// default endpoint as the validation primary (S2g's first attempt was
		// refused as "mixed transports" for exactly this reason) — the list's
		// first entry IS the primary.
		first := strings.Split(cfg.endpointListRaw, ",")[0]
		cfg.endpoint = strings.TrimSpace(first)
	}
	var epErr error
	cfg.endpointList, epErr = parseEndpointList(cfg.endpoint, cfg.endpointListRaw)
	if epErr != nil {
		return cfg, epErr
	}
	if cfg.checkpoint < 0 {
		return cfg, fmt.Errorf("-checkpoint must be >= 0")
	}
	return cfg, nil
}

// parseEndpointList splits the -endpoints value and validates the transport
// homogeneity: a mixed ws/gRPC list would silently split the fleet across
// incompatible transports. Empty or absent yields the single -endpoint form.
func parseEndpointList(primary, raw string) ([]string, error) {
	if strings.TrimSpace(raw) == "" {
		return []string{primary}, nil
	}
	parts := strings.Split(raw, ",")
	list := make([]string, 0, len(parts))
	seen := make(map[string]bool, len(parts))
	kind := transportKind(primary)
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			return nil, fmt.Errorf("-endpoints contains an empty entry")
		}
		k := transportKind(p)
		if k == "" {
			return nil, fmt.Errorf("-endpoints entry %q is not classifiable as ws or gRPC", p)
		}
		if k != kind {
			return nil, fmt.Errorf("-endpoints mixes transports: %q is %s but -endpoint is %s", p, k, kind)
		}
		if seen[p] {
			return nil, fmt.Errorf("-endpoints contains duplicate entry %q", p)
		}
		seen[p] = true
		list = append(list, p)
	}
	return list, nil
}

func main() {
	cfg, err := parseFlags(os.Args[1:])
	if err != nil {
		fmt.Fprintf(os.Stderr, "loadgen: %v\n", err)
		os.Exit(2)
	}

	rep, err := run(cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "loadgen: %v\n", err)
		os.Exit(1)
	}

	if cfg.jsonOut {
		data, err := json.Marshal(rep)
		if err != nil {
			fmt.Fprintf(os.Stderr, "loadgen: marshal report: %v\n", err)
			os.Exit(1)
		}
		fmt.Println(string(data))
	} else {
		fmt.Print(renderText(rep))
	}
}

// pubPayload is the publication body of the load generator (spec §2.3): the
// receiver's OnMessage measures now - sent_at_unix_nano as the e2e latency.
type pubPayload struct {
	User           string `json:"user"`
	Seq            uint64 `json:"seq"`
	SentAtUnixNano int64  `json:"sent_at_unix_nano"`
}

// gapReport is the aggregate seq-gap view (spec §2.5): per-(conn, channel)
// adjacent offset differences > 1 counted as one gap each, aggregated into
// the total event count, the number of channels affected and the worst
// single channel. Channels whose offset family turned out to be redis
// stream IDs (monotonic, non-dense — see streamOffsetThreshold) are excluded
// from the gap counts and reported under StreamOffsetChannels instead.
type gapReport struct {
	Total                uint64 `json:"total"`
	ChannelsAffected     uint64 `json:"channels_affected"`
	MaxSingleChannel     uint64 `json:"max_single_channel"`
	StreamOffsetChannels uint64 `json:"stream_offset_channels"`
}

// gapKey is the observation identity of the gap tracker: ONE receiving
// connection on ONE channel. Per-receiver keying localizes a real hole to
// the receivers it hit (the wire guarantees per-connection ordering, so a
// dense channel cannot produce a false gap by interleaving alone).
type gapKey struct {
	conn    int
	channel string
}

// streamOffsetThreshold classifies a channel's offset domain. The two
// brokers expose different offset families on the wire: the memory broker
// assigns dense per-channel seqs (1,2,3,… — adjacent-difference gap logic
// applies), while the redis broker's offset is the redis STREAM ID
// (ms-timestamp « 16 | seq — monotonic and non-dense BY DESIGN; the
// calibration probe measured adjacent deltas of ~2.1e8 on a 5 msg/s
// channel). The S1M-07 tracker assumed the dense family, so a redis run
// counted nearly every delivery as a "gap" (5874 on the 1k stage while the
// server counted zero drops: client received == server delivered, exactly).
// A delta above the threshold marks the channel stream-offset and its gaps
// stop counting (reported separately) — redis-stream IDs are ≥ 2^44 by
// construction, dense seqs stay far below any realistic campaign.
const streamOffsetThreshold = 1 << 24

// gapStats tracks the last offset seen per (connection, channel). A single
// mutex is fine: the tracker is touched once per received message and its
// critical sections are map reads/writes only. Bounded by the fleet's
// subscription set (conns × sub-per-conn entries) plus one bool per channel.
type gapStats struct {
	mu             sync.Mutex
	last           map[gapKey]uint64
	perKey         map[gapKey]uint64
	perChannel     map[string]uint64
	streamDomain   map[string]bool
	channelsHit    uint64
	streamChannels uint64
	total          uint64
}

func newGapStats() *gapStats {
	return &gapStats{
		last:         make(map[gapKey]uint64),
		perKey:       make(map[gapKey]uint64),
		perChannel:   make(map[string]uint64),
		streamDomain: make(map[string]bool),
	}
}

// Observe folds one offset into the per-(conn, channel) gap accounting.
// Offsets that move backwards (replays, duplicates) never count as gaps and
// never move the high-water mark. Channels whose offsets belong to the
// stream-ID family are high-water tracked only (their gaps are not
// countable — see streamOffsetThreshold).
func (g *gapStats) Observe(conn int, channel string, offset uint64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	k := gapKey{conn: conn, channel: channel}
	last, seen := g.last[k]
	if seen && offset > last+1 {
		if g.streamDomain[channel] {
			// Stream-ID domain: a jump is the offset family, not a hole.
		} else if offset-last > streamOffsetThreshold {
			g.streamDomain[channel] = true
			g.streamChannels++
		} else {
			g.total++
			g.perKey[k]++
			if g.perChannel[channel] == 0 {
				g.channelsHit++
			}
			g.perChannel[channel]++
		}
	}
	if !seen || offset > last {
		g.last[k] = offset
	}
}

func (g *gapStats) snapshot() gapReport {
	g.mu.Lock()
	defer g.mu.Unlock()
	maxSingle := uint64(0)
	for _, n := range g.perKey {
		if n > maxSingle {
			maxSingle = n
		}
	}
	return gapReport{
		Total:                g.total,
		ChannelsAffected:     g.channelsHit,
		MaxSingleChannel:     maxSingle,
		StreamOffsetChannels: g.streamChannels,
	}
}

// histogram is a lock-free log-bucket latency histogram (spec §2.5: no new
// dependencies). Buckets span 10µs → 30s, each 1.5× the previous; bucket 0
// also swallows everything below 10µs and observations beyond 30s land in
// the overflow counter. Percentiles interpolate linearly inside the bucket
// the target count falls into — bucket-accurate, not sample-accurate, which
// is the documented reading for a dependency-free histogram.
const (
	histMin    = 10 * time.Microsecond
	histMax    = 30 * time.Second
	histFactor = 1.5
)

type histogram struct {
	bounds   []int64 // upper bound of each bucket, nanoseconds; last == int64(histMax)
	counts   []atomic.Uint64
	overflow atomic.Uint64
	count    atomic.Uint64
	sumNanos atomic.Int64
}

func newHistogram() *histogram {
	var bounds []int64
	for v := float64(histMin); v < float64(histMax); v *= histFactor {
		bounds = append(bounds, int64(math.Ceil(v)))
	}
	bounds = append(bounds, int64(histMax))
	return &histogram{bounds: bounds, counts: make([]atomic.Uint64, len(bounds))}
}

// bucketIndex returns the index of the first bucket whose upper bound can
// hold d; len(bounds) means overflow.
func (h *histogram) bucketIndex(d time.Duration) int {
	n := int64(d)
	lo, hi := 0, len(h.bounds)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if h.bounds[mid] < n {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

func (h *histogram) Observe(d time.Duration) {
	idx := h.bucketIndex(d)
	if idx >= len(h.counts) {
		h.overflow.Add(1)
	} else {
		h.counts[idx].Add(1)
	}
	h.count.Add(1)
	h.sumNanos.Add(int64(d))
}

// histSnapshot is a consistent read of a histogram for percentile and
// report rendering.
type histSnapshot struct {
	count    uint64
	sumNanos int64
	bounds   []int64
	buckets  []uint64
	overflow uint64
}

func (h *histogram) snapshot() histSnapshot {
	s := histSnapshot{
		count:    h.count.Load(),
		sumNanos: h.sumNanos.Load(),
		overflow: h.overflow.Load(),
		bounds:   h.bounds,
		buckets:  make([]uint64, len(h.counts)),
	}
	for i := range h.counts {
		s.buckets[i] = h.counts[i].Load()
	}
	return s
}

// quantile interpolates the q-quantile inside the bucket holding the target
// sample. Zero samples yield zero; a target beyond every populated bucket
// (pure overflow) is capped at histMax.
func (s *histSnapshot) quantile(q float64) time.Duration {
	if s.count == 0 {
		return 0
	}
	target := uint64(math.Ceil(q * float64(s.count)))
	var cumulative uint64
	lower := int64(0)
	for i, c := range s.buckets {
		if cumulative+c >= target {
			if c == 0 {
				return time.Duration(s.bounds[i])
			}
			frac := float64(target-cumulative) / float64(c)
			offset := int64(math.Round(frac * float64(s.bounds[i]-lower)))
			return time.Duration(lower + offset)
		}
		cumulative += c
		lower = s.bounds[i]
	}
	return time.Duration(s.bounds[len(s.bounds)-1])
}

// histogramReport is the JSON/text face of one histogram.
type histogramReport struct {
	Count    uint64             `json:"count"`
	SumMs    float64            `json:"sum_ms"`
	MeanMs   float64            `json:"mean_ms"`
	P50Ms    float64            `json:"p50_ms"`
	P90Ms    float64            `json:"p90_ms"`
	P99Ms    float64            `json:"p99_ms"`
	P999Ms   float64            `json:"p999_ms"`
	Overflow uint64             `json:"overflow"`
	Buckets  []histBucketReport `json:"buckets"`
}

// histBucketReport is one bucket: LtMs is the bucket's upper bound in
// milliseconds, Count the samples below it (and above the previous bucket).
type histBucketReport struct {
	LtMs  float64 `json:"lt_ms"`
	Count uint64  `json:"count"`
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

func (s histSnapshot) report() histogramReport {
	buckets := make([]histBucketReport, len(s.buckets))
	for i, c := range s.buckets {
		buckets[i] = histBucketReport{LtMs: float64(s.bounds[i]) / float64(time.Millisecond), Count: c}
	}
	mean := time.Duration(0)
	if s.count > 0 {
		mean = time.Duration(s.sumNanos / int64(s.count))
	}
	return histogramReport{
		Count:    s.count,
		SumMs:    float64(s.sumNanos) / float64(time.Millisecond),
		MeanMs:   ms(mean),
		P50Ms:    ms(s.quantile(0.5)),
		P90Ms:    ms(s.quantile(0.9)),
		P99Ms:    ms(s.quantile(0.99)),
		P999Ms:   ms(s.quantile(0.999)),
		Overflow: s.overflow,
		Buckets:  buckets,
	}
}

// reportConfig records the effective configuration in the report so a
// -json line is self-describing for the campaign.
type reportConfig struct {
	Endpoint     string   `json:"endpoint"`
	Endpoints    []string `json:"endpoints,omitempty"`
	Namespace    string   `json:"namespace"`
	Conns        int      `json:"conns"`
	Ramp         float64  `json:"ramp"`
	SubPerConn   int      `json:"sub_per_conn"`
	PubRate      float64  `json:"pub_rate"`
	RoomSize     int      `json:"room_size"`
	Churn        float64  `json:"churn"`
	DurationMs   float64  `json:"duration_ms"`
	TokenUsed    bool     `json:"token_used"`
	AdminUsed    bool     `json:"admin_used"`
	Metrics      bool     `json:"metrics_used"`
	CheckpointMs float64  `json:"checkpoint_ms"`
}

// loadgenEvent is one externally-triggered timeline marker (SIGUSR1): the
// campaign script raises it around node kills / Redis restarts / drain
// triggers so the report carries the fault-injection anchors aligned with
// the .log wall clock.
type loadgenEvent struct {
	Kind       string  `json:"kind"`
	WallUnixMs int64   `json:"wall_unix_ms"`
	UptimeMs   float64 `json:"uptime_ms"`
	Label      string  `json:"label"`
}

// report carries every §2.5 observation: uptime, connection counts,
// per-code disconnects, reconnects, the two latency histograms, the seq-gap
// aggregate, the publish/subscription totals, and the S1M-21 additions
// (received counter, presence counters, server-metrics readings, checkpoint
// series and event markers).
type report struct {
	Config              reportConfig      `json:"config"`
	UptimeMs            float64           `json:"uptime_ms"`
	Rooms               int               `json:"rooms"`
	ConnsTarget         int               `json:"conns_target"`
	ConnsEstablished    uint64            `json:"conns_established"`
	ConnsActive         uint64            `json:"conns_active"`
	ConnsFailed         uint64            `json:"conns_failed"`
	SubscriptionsTotal  uint64            `json:"subscriptions_total"`
	PublishesTotal      uint64            `json:"publishes_total"`
	PublishErrors       uint64            `json:"publish_errors"`
	ReceivedTotal       uint64            `json:"received_total"`
	ChurnKicks          uint64            `json:"churn_kicks"`
	ChurnErrors         uint64            `json:"churn_errors"`
	ReconnectAttempts   uint64            `json:"reconnect_attempts"`
	Reconnects          uint64            `json:"reconnects"`
	DisconnectCodes     map[string]uint64 `json:"disconnect_codes"`
	DisconnectTerminal  uint64            `json:"disconnect_terminal"`
	DisconnectResumable uint64            `json:"disconnect_resumable"`
	ResumeLatency       *histogramReport  `json:"resume_latency"`
	E2ELatency          *histogramReport  `json:"e2e_latency"`
	SeqGaps             gapReport         `json:"seq_gaps"`
	Presence            presenceReport    `json:"presence"`
	ServerMetrics       *metricsReport    `json:"server_metrics,omitempty"`
	Checkpoints         []checkpointLine  `json:"checkpoints"`
	Events              []loadgenEvent    `json:"events"`
}

// lgConn is one load-generator connection slot.
type lgConn struct {
	idx int
	cl  messageloopgo.Client
	// live is true once the ramp Connect succeeded; the slot then
	// participates in publishing and churn for the rest of the run
	// (including the reconnect windows churn opens).
	live atomic.Bool
	// detectAt is the unix-nano timestamp the current disconnect was first
	// noticed via OnError; zero means no disconnect is pending. It is the
	// start of every resume-latency measurement and the shutdown quiesce
	// signal.
	detectAt atomic.Int64
}

type runStats struct {
	established       atomic.Uint64
	dialFailures      atomic.Uint64
	subscribeFailures atomic.Uint64
	subscriptions     atomic.Uint64
	publishes         atomic.Uint64
	publishErrors     atomic.Uint64
	received          atomic.Uint64
	churnKicks        atomic.Uint64
	churnErrors       atomic.Uint64
	reconnectAttempts atomic.Uint64
	reconnects        atomic.Uint64
	pendingResumes    atomic.Int64
	e2e               *histogram
	resume            *histogram
	gaps              *gapStats
	presence          *presenceStats
	codeMu            sync.Mutex
	codes             map[uint32]uint64
}

func newRunStats() *runStats {
	return &runStats{
		e2e:      newHistogram(),
		resume:   newHistogram(),
		gaps:     newGapStats(),
		presence: newPresenceStats(),
		codes:    make(map[uint32]uint64),
	}
}

func (s *runStats) recordDisconnect(dis *messageloopgo.DisconnectError) {
	s.codeMu.Lock()
	s.codes[dis.Code]++
	s.codeMu.Unlock()
}

// codesSnapshot copies the per-code counters (bounded by the disconnect-code
// domain — a fixed family, per design §5.1).
func (s *runStats) codesSnapshot() map[string]uint64 {
	s.codeMu.Lock()
	defer s.codeMu.Unlock()
	out := make(map[string]uint64, len(s.codes))
	for code, n := range s.codes {
		out[strconv.FormatUint(uint64(code), 10)] = n
	}
	return out
}

type loadgen struct {
	cfg          config
	rooms        int
	conns        []*lgConn
	stats        *runStats
	start        time.Time
	metrics      *metricsTracker
	checkpointMu sync.Mutex
	checkpoints  []checkpointLine
	eventMu      sync.Mutex
	events       []loadgenEvent
}

// endpointFor returns the endpoint connection i dials: connection i is bound
// to list[i mod n] for the whole run (the SDK redials its original address on
// every auto-reconnect; a Redirect may steer a single reconnect, after which
// the binding stays the fleet's shape contract).
func (g *loadgen) endpointFor(i int) string {
	list := g.cfg.endpointList
	if len(list) == 0 {
		return g.cfg.endpoint
	}
	return list[i%len(list)]
}

// roomCount is R = ceil(conns / room_size) (spec §2.3).
func roomCount(conns, roomSize int) int {
	if conns <= 0 || roomSize <= 0 {
		return 0
	}
	return (conns + roomSize - 1) / roomSize
}

// roomChannelForRoom is the channel of room r: <ns>:loadgen.room.<r>.
// Channel names carry exactly one namespace delimiter (pkg/topics grammar),
// so the topic part uses "." separators.
func roomChannelForRoom(ns string, r int) string {
	return fmt.Sprintf("%s:loadgen.room.%d", ns, r)
}

// roomChannel is the room channel of connection i: the room is
// floor(i/roomSize) (spec §2.3).
func roomChannel(ns string, i, roomSize int) string {
	return roomChannelForRoom(ns, i/roomSize)
}

// channelsForConn returns the full subscription set of connection i: the
// room channel first, then sub-per-conn-1 exclusive
// <ns>:loadgen.conn.<i>.<k> channels (subscription state and resume cost,
// never publish traffic).
func channelsForConn(ns string, i, roomSize, subPerConn int) []string {
	chs := make([]string, 0, subPerConn)
	chs = append(chs, roomChannel(ns, i, roomSize))
	for k := 0; k < subPerConn-1; k++ {
		chs = append(chs, fmt.Sprintf("%s:loadgen.conn.%d.%d", ns, i, k))
	}
	return chs
}

// serverAPIClient is the churn control channel: the Server API gRPC surface
// with bearer-token metadata, following the _examples/chatroom APIClient
// shape (grpc.NewClient + authorization: Bearer).
type serverAPIClient struct {
	conn   *grpc.ClientConn
	client serverv2.APIServiceClient
	token  string
}

func dialServerAPI(addr, token string) (*serverAPIClient, error) {
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, fmt.Errorf("dial server API %s: %w", addr, err)
	}
	return &serverAPIClient{conn: conn, client: serverv2.NewAPIServiceClient(conn), token: token}, nil
}

func (s *serverAPIClient) close() error { return s.conn.Close() }

// disconnectSessions kicks sessions by id with a resumable disconnect. The
// request targets Sessions, not Users: anonymous deployments (require_auth
// off — the default smoke shape) never bind a user id, while session ids are
// addressable in both modes.
func (s *serverAPIClient) disconnectSessions(ctx context.Context, sessionIDs []string, code uint32, reason string) error {
	if s.token != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+s.token)
	}
	_, err := s.client.Disconnect(ctx, &serverv2.DisconnectRequest{
		Sessions: sessionIDs,
		Code:     code,
		Reason:   reason,
	})
	return err
}

// run drives one load generation and returns its report.
func run(cfg config) (*report, error) {
	g := &loadgen{
		cfg:   cfg,
		rooms: roomCount(cfg.conns, cfg.roomSize),
		conns: make([]*lgConn, cfg.conns),
		stats: newRunStats(),
	}
	for i := range g.conns {
		g.conns[i] = &lgConn{idx: i}
	}
	g.start = time.Now()

	runCtx, runCancel := context.WithCancel(context.Background())
	defer runCancel()
	sigCtx, stopSignals := signal.NotifyContext(runCtx, os.Interrupt, syscall.SIGTERM)
	defer stopSignals()

	var churnAPI *serverAPIClient
	if cfg.churn > 0 {
		api, err := dialServerAPI(cfg.adminAddr, cfg.adminToken)
		if err != nil {
			return nil, err
		}
		// Best-effort close: the churn path's telemetry already counted its
		// errors; a shutdown RPC failure is nothing the report can act on.
		defer func() { _ = api.close() }()
		churnAPI = api
	}

	if cfg.metricsAddr != "" {
		g.metrics = newMetricsTracker(cfg.metricsAddr, cfg.metricsToken, metricsScrapeInterval)
		metricsDone := make(chan struct{})
		defer close(metricsDone)
		go g.metrics.loop(metricsDone)
	}

	// SIGUSR1 is the event-marker channel: the campaign script raises it
	// around fault injections (node kill, Redis restart, drain trigger) and
	// the marker lands in the stdout stream (wall-clock aligned with the
	// .log) and in the final report's event list.
	annotateCh := make(chan os.Signal, 8)
	signal.Notify(annotateCh, syscall.SIGUSR1)
	defer func() { signal.Stop(annotateCh) }()
	go func() {
		for range annotateCh {
			g.annotate("sigusr1")
		}
	}()

	var checkpointDone chan struct{}
	if cfg.checkpoint > 0 {
		checkpointDone = make(chan struct{})
		go g.checkpointLoop(sigCtx, checkpointDone)
	}

	rampDone := make(chan struct{})
	go func() {
		defer close(rampDone)
		g.ramp(sigCtx)
	}()

	var loops sync.WaitGroup
	if cfg.pubRate > 0 {
		loops.Add(1)
		go func() {
			defer loops.Done()
			g.publishLoop(sigCtx)
		}()
	}
	if churnAPI != nil {
		loops.Add(1)
		go func() {
			defer loops.Done()
			g.churnLoop(sigCtx, churnAPI)
		}()
	}

	timer := time.NewTimer(cfg.duration)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-sigCtx.Done():
	}

	// -duration reached or signal received: stop ramp, publishes and churn,
	// then give in-flight reconnects a bounded window to settle (§2.5).
	runCancel()
	stopSignals()
	<-rampDone
	loops.Wait()
	if checkpointDone != nil {
		close(checkpointDone)
	}
	g.awaitReconnectQuiesce(reconnectQuiesceWindow)

	// Count the still-connected slots before the teardown close: the report's
	// conns_active describes the end of the measurement window, not the
	// shutdown itself.
	active := uint64(0)
	for _, conn := range g.conns {
		if conn.cl != nil && conn.cl.IsConnected() {
			active++
		}
	}

	for _, conn := range g.conns {
		if conn.cl != nil {
			_ = conn.cl.Close()
		}
	}

	return g.buildReport(active), nil
}

// checkpointLoop emits one checkpoint line every cfg.checkpoint until ctx is
// cancelled or done closes. active is approximated with the established
// counter minus terminal disconnects during the run; the precise per-slot
// IsConnected poll is the shutdown-time face only (polling 50k slots every
// interval would cost more than the checkpoint is worth — the established
// count plus the disconnect-code counters give the drift picture).
func (g *loadgen) checkpointLoop(ctx context.Context, done <-chan struct{}) {
	ticker := time.NewTicker(g.cfg.checkpoint)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-done:
			return
		case <-ticker.C:
			line := g.checkpointNow(g.stats.established.Load())
			fmt.Println(renderCheckpointLine(line))
			g.checkpointMu.Lock()
			g.checkpoints = append(g.checkpoints, line)
			g.checkpointMu.Unlock()
		}
	}
}

// annotate records one externally-triggered event marker: printed as a JSON
// line on stdout (wall-clock aligned with the campaign .log) and kept for
// the final report's event list.
func (g *loadgen) annotate(label string) {
	ev := loadgenEvent{
		Kind:       "annotate",
		WallUnixMs: time.Now().UnixMilli(),
		UptimeMs:   ms(time.Since(g.start)),
		Label:      label,
	}
	fmt.Println(renderEventLine(ev))
	g.eventMu.Lock()
	g.events = append(g.events, ev)
	g.eventMu.Unlock()
}

// renderEventLine renders one event marker as a single-line JSON object.
func renderEventLine(ev loadgenEvent) string {
	data, err := json.Marshal(map[string]any{"loadgen_event": ev})
	if err != nil {
		return fmt.Sprintf(`{"loadgen_event":{"kind":%q,"label":%q}}`, ev.Kind, ev.Label)
	}
	return string(data)
}

// ramp connects the fleet. ramp <= 0 connects everything at once (bounded by
// maxDialConcurrency concurrent dials); a positive ramp paces one connection
// per tick.
func (g *loadgen) ramp(ctx context.Context) {
	if g.cfg.ramp <= 0 {
		sem := make(chan struct{}, maxDialConcurrency)
		var wg sync.WaitGroup
		for i := 0; i < g.cfg.conns; i++ {
			select {
			case <-ctx.Done():
				wg.Wait()
				return
			case sem <- struct{}{}:
			}
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				defer func() { <-sem }()
				g.connectConn(ctx, i)
			}(i)
		}
		wg.Wait()
		return
	}

	interval := time.Duration(float64(time.Second) / g.cfg.ramp)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for i := 0; i < g.cfg.conns; i++ {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		g.connectConn(ctx, i)
	}
}

// connectConn dials, registers the observation callbacks, connects and
// subscribes the connection's channel set. A failure is counted and the slot
// stays dead for the rest of the run (no retry: the fleet shape is what the
// scenarios expect).
func (g *loadgen) connectConn(ctx context.Context, i int) {
	conn := g.conns[i]
	endpoint := g.endpointFor(i)

	opts := []messageloopgo.Option{
		messageloopgo.WithClientID(fmt.Sprintf("loadgen-conn-%d-%d", i, 1)),
		messageloopgo.WithAutoReconnect(true),
	}
	if g.cfg.token != "" {
		opts = append(opts, messageloopgo.WithToken(g.cfg.token))
	}

	var cl messageloopgo.Client
	var err error
	if transportKind(endpoint) == "ws" {
		cl, err = messageloopgo.Dial(endpoint, opts...)
	} else {
		cl, err = messageloopgo.DialGRPC(endpoint, opts...)
	}
	if err != nil {
		g.stats.dialFailures.Add(1)
		return
	}
	conn.cl = cl

	// Callbacks must be live before Connect so nothing between the Connected
	// frame and registration is missed.
	g.registerCallbacks(conn)

	connectCtx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()
	if err := cl.Connect(connectCtx); err != nil {
		if ctx.Err() == nil {
			g.stats.dialFailures.Add(1)
		}
		_ = cl.Close()
		conn.cl = nil
		return
	}

	channels := channelsForConn(g.cfg.namespace, i, g.cfg.roomSize, g.cfg.subPerConn)
	if err := cl.Subscribe(channels...); err != nil {
		if ctx.Err() == nil {
			g.stats.subscribeFailures.Add(1)
		}
		_ = cl.Close()
		conn.cl = nil
		return
	}
	g.stats.subscriptions.Add(uint64(len(channels)))
	g.stats.established.Add(1)
	conn.live.Store(true)
}

// registerCallbacks wires the §2.5 observation surface onto the SDK
// callbacks: e2e latency and seq gaps on OnMessage, disconnect codes and
// detection on OnError, attempt counts on OnReconnecting and the resume
// latency completion on OnReconnected.
func (g *loadgen) registerCallbacks(conn *lgConn) {
	conn.cl.OnMessage(func(msgs []*messageloopgo.Message) {
		now := time.Now()
		g.stats.received.Add(uint64(len(msgs)))
		for _, m := range msgs {
			// The OnMessage surface does not carry the replay flag (it is a
			// field of the SDK's ReceivedMessage API, not of Message), so
			// recovery-replay frames are not filtered here. In anonymous
			// deployments there are no replays (no resumable sessions); in
			// authenticated churn runs they surface as outlier buckets, and
			// the gap tracker below tolerates backwards offsets by design.
			var p pubPayload
			if err := m.DataAs(&p); err == nil && p.SentAtUnixNano != 0 {
				g.stats.e2e.Observe(now.Sub(time.Unix(0, p.SentAtUnixNano)))
			}
			if offStr := m.GetMetadata(offsetMetadataKey); offStr != "" {
				if off, err := strconv.ParseUint(offStr, 10, 64); err == nil {
					g.stats.gaps.Observe(conn.idx, m.GetMetadata(channelMetadataKey), off)
				}
			}
		}
	})
	// Presence observation (S1M-21 §2a): every event feeds the counters —
	// self-event filter, per-channel join/leave balance — with zero cost on
	// runs whose channels carry no presence (the callback simply never
	// fires). The wire PresenceEvent carries OccupancyGen but the SDK's
	// public PresenceEvent type does not expose it, so gen monotonicity is
	// NOT client-assertable from loadgen (registered deviation; the server
	// frame rate is asserted via the /metrics face instead).
	conn.cl.OnPresence(func(ev messageloopgo.PresenceEvent) {
		own := ""
		if conn.cl != nil {
			own = conn.cl.SessionID()
		}
		g.stats.presence.Observe(ev, own)
	})
	conn.cl.OnError(func(err error) {
		var dis *messageloopgo.DisconnectError
		if errors.As(err, &dis) {
			g.stats.recordDisconnect(dis)
		}
		// Disconnect detection (§2.5): the first error observed on a live
		// slot starts the resume-latency clock; reconnect-attempt failures
		// land here too and the CAS keeps the first timestamp.
		if conn.live.Load() && conn.detectAt.CompareAndSwap(0, time.Now().UnixNano()) {
			g.stats.pendingResumes.Add(1)
		}
	})
	conn.cl.OnReconnecting(func(int) {
		g.stats.reconnectAttempts.Add(1)
	})
	conn.cl.OnReconnected(func(string) {
		g.stats.reconnects.Add(1)
		if prev := conn.detectAt.Swap(0); prev != 0 {
			g.stats.pendingResumes.Add(-1)
			g.stats.resume.Observe(time.Since(time.Unix(0, prev)))
		}
	})
}

// publishLoop drives the -pub-rate total publication rate across the room
// set, round-robin by room number, each publication sent by a random live
// connection (spec §2.3). Rates above 1000/s are batched per millisecond
// tick.
func (g *loadgen) publishLoop(ctx context.Context) {
	perTick := 1
	interval := time.Duration(float64(time.Second) / g.cfg.pubRate)
	if interval < publishTickInterval {
		interval = publishTickInterval
		perTick = int(math.Round(g.cfg.pubRate * float64(publishTickInterval) / float64(time.Second)))
		if perTick < 1 {
			perTick = 1
		}
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	seq := uint64(0)
	room := 0

	publishOne := func() {
		i := g.pickLiveIndex(rng)
		if i < 0 {
			return
		}
		channel := roomChannelForRoom(g.cfg.namespace, room)
		room = (room + 1) % g.rooms
		seq++
		msg := messageloopgo.NewMessageWithData("loadgen.pub", messageloopgo.NewJSONData(map[string]any{
			"user":              fmt.Sprintf("loadgen-user-%d", i),
			"seq":               seq,
			"sent_at_unix_nano": time.Now().UnixNano(),
		}))
		g.stats.publishes.Add(1)
		if err := g.conns[i].cl.Publish(channel, msg); err != nil {
			g.stats.publishErrors.Add(1)
		}
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for n := 0; n < perTick; n++ {
				publishOne()
			}
		}
	}
}

// pickLiveIndex returns the index of a random live connection, probing
// randomly a bounded number of times; -1 when nothing is live.
func (g *loadgen) pickLiveIndex(rng *rand.Rand) int {
	for probe := 0; probe < 10; probe++ {
		i := rng.Intn(len(g.conns))
		conn := g.conns[i]
		if conn.live.Load() && conn.cl != nil && conn.cl.IsConnected() {
			return i
		}
	}
	return -1
}

// churnLoop kicks round(churn% × live connections) sessions every minute via
// the Server API; the SDK AutoReconnect then resumes them (the e2e phase-10
// shape).
func (g *loadgen) churnLoop(ctx context.Context, api *serverAPIClient) {
	ticker := time.NewTicker(churnInterval)
	defer ticker.Stop()
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			live := int(g.stats.established.Load())
			targets := int(math.Round(g.cfg.churn / 100 * float64(live)))
			if targets <= 0 {
				continue
			}
			sessionIDs := make([]string, 0, targets)
			for _, conn := range g.pickLiveConns(rng, targets) {
				// SessionID() is read at kick time: a slot that already
				// resumed presents its current session id.
				if sid := conn.cl.SessionID(); sid != "" {
					sessionIDs = append(sessionIDs, sid)
				}
			}
			if len(sessionIDs) == 0 {
				continue
			}
			g.stats.churnKicks.Add(uint64(len(sessionIDs)))
			if err := api.disconnectSessions(ctx, sessionIDs, churnDisconnectCode, churnDisconnectReason); err != nil {
				g.stats.churnErrors.Add(1)
			}
		}
	}
}

// pickLiveConns returns a uniform random sample of n live connection slots.
func (g *loadgen) pickLiveConns(rng *rand.Rand, n int) []*lgConn {
	live := make([]*lgConn, 0, len(g.conns))
	for _, conn := range g.conns {
		if conn.live.Load() && conn.cl != nil {
			live = append(live, conn)
		}
	}
	if n > len(live) {
		n = len(live)
	}
	rng.Shuffle(len(live), func(i, j int) { live[i], live[j] = live[j], live[i] })
	return live[:n]
}

// awaitReconnectQuiesce waits until no connection has a pending disconnect
// detection (every kicked connection reconnected) or until the window
// expires. Terminal disconnects keep the detection pending by design and
// simply consume the window.
func (g *loadgen) awaitReconnectQuiesce(max time.Duration) {
	deadline := time.Now().Add(max)
	for g.stats.pendingResumes.Load() > 0 && time.Now().Before(deadline) {
		time.Sleep(100 * time.Millisecond)
	}
}

// buildReport renders the §2.5 report from the run's counters. active is the
// still-connected count captured before the teardown close.
func (g *loadgen) buildReport(active uint64) *report {
	g.stats.codeMu.Lock()
	codes := make(map[string]uint64, len(g.stats.codes))
	terminal := uint64(0)
	resumable := uint64(0)
	for code, n := range g.stats.codes {
		codes[strconv.FormatUint(uint64(code), 10)] = n
		if (&messageloopgo.DisconnectError{Code: code}).Terminal() {
			terminal += n
		} else {
			resumable += n
		}
	}
	g.stats.codeMu.Unlock()

	resumeRep := g.stats.resume.snapshot().report()
	e2eRep := g.stats.e2e.snapshot().report()

	g.checkpointMu.Lock()
	checkpoints := make([]checkpointLine, len(g.checkpoints))
	copy(checkpoints, g.checkpoints)
	g.checkpointMu.Unlock()
	g.eventMu.Lock()
	events := make([]loadgenEvent, len(g.events))
	copy(events, g.events)
	g.eventMu.Unlock()

	var serverMetrics *metricsReport
	if g.metrics != nil {
		rep := g.metrics.report()
		serverMetrics = &rep
	}

	return &report{
		Config: reportConfig{
			Endpoint:     g.cfg.endpoint,
			Endpoints:    g.cfg.endpointList,
			Namespace:    g.cfg.namespace,
			Conns:        g.cfg.conns,
			Ramp:         g.cfg.ramp,
			SubPerConn:   g.cfg.subPerConn,
			PubRate:      g.cfg.pubRate,
			RoomSize:     g.cfg.roomSize,
			Churn:        g.cfg.churn,
			DurationMs:   ms(g.cfg.duration),
			TokenUsed:    g.cfg.token != "",
			AdminUsed:    g.cfg.adminAddr != "",
			Metrics:      g.cfg.metricsAddr != "",
			CheckpointMs: ms(g.cfg.checkpoint),
		},
		UptimeMs:            ms(time.Since(g.start)),
		Rooms:               g.rooms,
		ConnsTarget:         g.cfg.conns,
		ConnsEstablished:    g.stats.established.Load(),
		ConnsActive:         active,
		ConnsFailed:         g.stats.dialFailures.Load() + g.stats.subscribeFailures.Load(),
		SubscriptionsTotal:  g.stats.subscriptions.Load(),
		PublishesTotal:      g.stats.publishes.Load(),
		PublishErrors:       g.stats.publishErrors.Load(),
		ReceivedTotal:       g.stats.received.Load(),
		ChurnKicks:          g.stats.churnKicks.Load(),
		ChurnErrors:         g.stats.churnErrors.Load(),
		ReconnectAttempts:   g.stats.reconnectAttempts.Load(),
		Reconnects:          g.stats.reconnects.Load(),
		DisconnectCodes:     codes,
		DisconnectTerminal:  terminal,
		DisconnectResumable: resumable,
		ResumeLatency:       &resumeRep,
		E2ELatency:          &e2eRep,
		SeqGaps:             g.stats.gaps.snapshot(),
		Presence:            g.stats.presence.snapshot(true),
		ServerMetrics:       serverMetrics,
		Checkpoints:         checkpoints,
		Events:              events,
	}
}

// renderText renders the human-readable report face.
func renderText(r *report) string {
	var b strings.Builder
	endpoint := r.Config.Endpoint
	if len(r.Config.Endpoints) > 1 {
		endpoint = fmt.Sprintf("%s (+%d more endpoints)", endpoint, len(r.Config.Endpoints)-1)
	}
	fmt.Fprintf(&b, "loadgen report — %s (namespace %s)\n", endpoint, r.Config.Namespace)
	fmt.Fprintf(&b, "uptime %.1fs | rooms %d (room size %d) | sub-per-conn %d\n",
		r.UptimeMs/1000, r.Rooms, r.Config.RoomSize, r.Config.SubPerConn)
	fmt.Fprintf(&b, "connections: established %d / target %d, active %d, failed %d\n",
		r.ConnsEstablished, r.ConnsTarget, r.ConnsActive, r.ConnsFailed)
	fmt.Fprintf(&b, "subscriptions: %d | publishes: %d (errors %d) | received: %d | churn kicks: %d (errors %d)\n",
		r.SubscriptionsTotal, r.PublishesTotal, r.PublishErrors, r.ReceivedTotal, r.ChurnKicks, r.ChurnErrors)
	fmt.Fprintf(&b, "reconnects: %d (attempts %d)\n", r.Reconnects, r.ReconnectAttempts)
	if len(r.DisconnectCodes) == 0 {
		b.WriteString("disconnect codes: none\n")
	} else {
		fmt.Fprintf(&b, "disconnect codes: %v (terminal %d, resumable %d)\n",
			formatCodes(r.DisconnectCodes), r.DisconnectTerminal, r.DisconnectResumable)
	}
	b.WriteString("resume latency: " + renderHistogram(r.ResumeLatency) + "\n")
	b.WriteString("e2e latency:    " + renderHistogram(r.E2ELatency) + "\n")
	fmt.Fprintf(&b, "seq gaps: total %d, channels affected %d, max single channel %d\n",
		r.SeqGaps.Total, r.SeqGaps.ChannelsAffected, r.SeqGaps.MaxSingleChannel)
	if r.Presence.Channels > 0 {
		fmt.Fprintf(&b, "presence: joins %d, leaves %d, self-join %d, self-leave %d, unknown %d, channels %d, join-leave delta non-zero %d\n",
			r.Presence.Joins, r.Presence.Leaves, r.Presence.SelfJoin, r.Presence.SelfLeave,
			r.Presence.UnknownAction, r.Presence.Channels, len(r.Presence.JoinLeaveDelta))
	}
	if r.ServerMetrics != nil {
		fmt.Fprintf(&b, "server metrics: scrapes %d (errors %d)", r.ServerMetrics.Scrapes, r.ServerMetrics.Errors)
		for _, rd := range r.ServerMetrics.Readings {
			if rd.Last != nil && *rd.Last != 0 {
				fmt.Fprintf(&b, " | %s=%.4g", rd.Role, *rd.Last)
				if rd.RatePerS != nil {
					fmt.Fprintf(&b, "(%.4g/s)", *rd.RatePerS)
				}
			}
		}
		b.WriteString("\n")
	}
	if len(r.Checkpoints) > 0 {
		fmt.Fprintf(&b, "checkpoints: %d (interval %.0fs)\n", len(r.Checkpoints), r.Config.CheckpointMs/1000)
	}
	if len(r.Events) > 0 {
		fmt.Fprintf(&b, "events: %d", len(r.Events))
		for _, ev := range r.Events {
			fmt.Fprintf(&b, " | %.0fs:%s", ev.UptimeMs/1000, ev.Label)
		}
		b.WriteString("\n")
	}
	return b.String()
}

func formatCodes(codes map[string]uint64) string {
	keys := make([]string, 0, len(codes))
	for k := range codes {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%d", k, codes[k]))
	}
	return strings.Join(parts, ", ")
}

// renderHistogram summarizes one histogram as the four percentiles plus the
// non-zero buckets (upper bound in ms).
func renderHistogram(h *histogramReport) string {
	if h.Count == 0 {
		return "no samples"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "count %d p50 %.3fms p90 %.3fms p99 %.3fms p99.9 %.3fms | buckets",
		h.Count, h.P50Ms, h.P90Ms, h.P99Ms, h.P999Ms)
	for _, bucket := range h.Buckets {
		if bucket.Count > 0 {
			fmt.Fprintf(&b, " <=%.4gms:%d", bucket.LtMs, bucket.Count)
		}
	}
	if h.Overflow > 0 {
		fmt.Fprintf(&b, " >30s:%d", h.Overflow)
	}
	return b.String()
}
