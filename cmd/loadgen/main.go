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
	// metadata keys the SDK stamps on received messages (message.go).
	offsetMetadataKey  = "offset"
	channelMetadataKey = "channel"
)

// config is the parsed -flag set (spec s1m-07 §2.2).
type config struct {
	endpoint   string
	conns      int
	ramp       float64 // connections per second; 0 = connect everything at once
	subPerConn int
	pubRate    float64 // total publications per second; 0 = pure connection soak
	roomSize   int
	churn      float64 // percent of live connections kicked per minute
	duration   time.Duration
	adminAddr  string
	adminToken string
	token      string
	namespace  string
	jsonOut    bool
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
	return cfg, nil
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

// gapReport is the aggregate seq-gap view (spec §2.5): per-channel adjacent
// offset differences > 1 counted as one gap each, aggregated into the total
// event count, the number of channels affected and the worst single channel.
type gapReport struct {
	Total            uint64 `json:"total"`
	ChannelsAffected uint64 `json:"channels_affected"`
	MaxSingleChannel uint64 `json:"max_single_channel"`
}

// gapStats tracks the last offset seen per channel. A single mutex is fine:
// the tracker is touched once per received message and its critical sections
// are map reads/writes only.
type gapStats struct {
	mu         sync.Mutex
	last       map[string]uint64
	perChannel map[string]uint64
	total      uint64
}

func newGapStats() *gapStats {
	return &gapStats{last: make(map[string]uint64), perChannel: make(map[string]uint64)}
}

// Observe folds one offset into the per-channel gap accounting. Offsets that
// move backwards (replays, duplicates) never count as gaps and never move
// the high-water mark.
func (g *gapStats) Observe(channel string, offset uint64) {
	g.mu.Lock()
	defer g.mu.Unlock()
	last, seen := g.last[channel]
	if seen && offset > last+1 {
		g.total++
		g.perChannel[channel]++
	}
	if !seen || offset > last {
		g.last[channel] = offset
	}
}

func (g *gapStats) snapshot() gapReport {
	g.mu.Lock()
	defer g.mu.Unlock()
	maxSingle := uint64(0)
	for _, n := range g.perChannel {
		if n > maxSingle {
			maxSingle = n
		}
	}
	return gapReport{Total: g.total, ChannelsAffected: uint64(len(g.perChannel)), MaxSingleChannel: maxSingle}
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
// -json line is self-describing for S1M-08.
type reportConfig struct {
	Endpoint   string  `json:"endpoint"`
	Namespace  string  `json:"namespace"`
	Conns      int     `json:"conns"`
	Ramp       float64 `json:"ramp"`
	SubPerConn int     `json:"sub_per_conn"`
	PubRate    float64 `json:"pub_rate"`
	RoomSize   int     `json:"room_size"`
	Churn      float64 `json:"churn"`
	DurationMs float64 `json:"duration_ms"`
	TokenUsed  bool    `json:"token_used"`
	AdminUsed  bool    `json:"admin_used"`
}

// report carries every §2.5 observation: uptime, connection counts,
// per-code disconnects, reconnects, the two latency histograms, the seq-gap
// aggregate, and the publish/subscription totals.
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
	churnKicks        atomic.Uint64
	churnErrors       atomic.Uint64
	reconnectAttempts atomic.Uint64
	reconnects        atomic.Uint64
	pendingResumes    atomic.Int64
	e2e               *histogram
	resume            *histogram
	gaps              *gapStats
	codeMu            sync.Mutex
	codes             map[uint32]uint64
}

func newRunStats() *runStats {
	return &runStats{
		e2e:    newHistogram(),
		resume: newHistogram(),
		gaps:   newGapStats(),
		codes:  make(map[uint32]uint64),
	}
}

func (s *runStats) recordDisconnect(dis *messageloopgo.DisconnectError) {
	s.codeMu.Lock()
	s.codes[dis.Code]++
	s.codeMu.Unlock()
}

type loadgen struct {
	cfg   config
	rooms int
	conns []*lgConn
	stats *runStats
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

	start := time.Now()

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

	return g.buildReport(start, active), nil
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

	opts := []messageloopgo.Option{
		messageloopgo.WithClientID(fmt.Sprintf("loadgen-conn-%d-%d", i, 1)),
		messageloopgo.WithAutoReconnect(true),
	}
	if g.cfg.token != "" {
		opts = append(opts, messageloopgo.WithToken(g.cfg.token))
	}

	var cl messageloopgo.Client
	var err error
	if transportKind(g.cfg.endpoint) == "ws" {
		cl, err = messageloopgo.Dial(g.cfg.endpoint, opts...)
	} else {
		cl, err = messageloopgo.DialGRPC(g.cfg.endpoint, opts...)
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
					g.stats.gaps.Observe(m.GetMetadata(channelMetadataKey), off)
				}
			}
		}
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
func (g *loadgen) buildReport(start time.Time, active uint64) *report {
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

	return &report{
		Config: reportConfig{
			Endpoint:   g.cfg.endpoint,
			Namespace:  g.cfg.namespace,
			Conns:      g.cfg.conns,
			Ramp:       g.cfg.ramp,
			SubPerConn: g.cfg.subPerConn,
			PubRate:    g.cfg.pubRate,
			RoomSize:   g.cfg.roomSize,
			Churn:      g.cfg.churn,
			DurationMs: ms(g.cfg.duration),
			TokenUsed:  g.cfg.token != "",
			AdminUsed:  g.cfg.adminAddr != "",
		},
		UptimeMs:            ms(time.Since(start)),
		Rooms:               g.rooms,
		ConnsTarget:         g.cfg.conns,
		ConnsEstablished:    g.stats.established.Load(),
		ConnsActive:         active,
		ConnsFailed:         g.stats.dialFailures.Load() + g.stats.subscribeFailures.Load(),
		SubscriptionsTotal:  g.stats.subscriptions.Load(),
		PublishesTotal:      g.stats.publishes.Load(),
		PublishErrors:       g.stats.publishErrors.Load(),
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
	}
}

// renderText renders the human-readable report face.
func renderText(r *report) string {
	var b strings.Builder
	fmt.Fprintf(&b, "loadgen report — %s (namespace %s)\n", r.Config.Endpoint, r.Config.Namespace)
	fmt.Fprintf(&b, "uptime %.1fs | rooms %d (room size %d) | sub-per-conn %d\n",
		r.UptimeMs/1000, r.Rooms, r.Config.RoomSize, r.Config.SubPerConn)
	fmt.Fprintf(&b, "connections: established %d / target %d, active %d, failed %d\n",
		r.ConnsEstablished, r.ConnsTarget, r.ConnsActive, r.ConnsFailed)
	fmt.Fprintf(&b, "subscriptions: %d | publishes: %d (errors %d) | churn kicks: %d (errors %d)\n",
		r.SubscriptionsTotal, r.PublishesTotal, r.PublishErrors, r.ChurnKicks, r.ChurnErrors)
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
