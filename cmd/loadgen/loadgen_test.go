package main

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/pkg/topics"
	messageloopgo "github.com/deeplooplabs/messageloop/sdks/go"
)

// --- channel model (spec §2.3) ---

func TestRoomCount(t *testing.T) {
	assert := assert.New(t)
	assert.Equal(0, roomCount(0, 10000))
	assert.Equal(1, roomCount(1, 10000))
	assert.Equal(1, roomCount(100, 10000))
	assert.Equal(1, roomCount(10000, 10000))
	assert.Equal(2, roomCount(10001, 10000))
	assert.Equal(2, roomCount(20000, 10000))
	assert.Equal(3, roomCount(25000, 10000))
	assert.Equal(3, roomCount(29999, 10000))
}

func TestRoomChannelBelonging(t *testing.T) {
	assert := assert.New(t)
	// Every member of a room shares exactly one channel.
	assert.Equal("dev:loadgen.room.0", roomChannel("dev", 0, 10000))
	assert.Equal("dev:loadgen.room.0", roomChannel("dev", 9999, 10000))
	assert.Equal("dev:loadgen.room.1", roomChannel("dev", 10000, 10000))
	assert.Equal("dev:loadgen.room.1", roomChannel("dev", 19999, 10000))
	assert.Equal("dev:loadgen.room.2", roomChannel("dev", 25000, 10000))
	// Small rooms (the whole-machine smoke shape) split the fleet too.
	assert.Equal("dev:loadgen.room.4", roomChannel("dev", 45, 10))
	// Channel names must satisfy the namespaced channel grammar.
	for _, ch := range []string{
		roomChannel("dev", 12345, 10000),
		roomChannelForRoom("dev", 7),
	} {
		assert.NoError(topics.ValidateChannel(ch), "channel %q", ch)
		ns, err := topics.NamespaceOf(ch)
		assert.NoError(err)
		assert.Equal("dev", ns)
	}
}

func TestChannelsForConn(t *testing.T) {
	assert := assert.New(t)

	// sub-per-conn 1: the room channel only.
	assert.Equal([]string{"dev:loadgen.room.0"}, channelsForConn("dev", 0, 10000, 1))
	assert.Equal([]string{"dev:loadgen.room.1"}, channelsForConn("dev", 10001, 10000, 1))

	// sub-per-conn 3: the room channel first, then two exclusive channels
	// that carry subscription state and resume cost but no publish traffic.
	got := channelsForConn("dev", 5, 10000, 3)
	assert.Equal([]string{
		"dev:loadgen.room.0",
		"dev:loadgen.conn.5.0",
		"dev:loadgen.conn.5.1",
	}, got)

	// Every channel is grammar-valid, namespaced and unique per connection.
	seen := make(map[string]bool)
	for _, ch := range channelsForConn("dev", 42, 10000, 4) {
		assert.NoError(topics.ValidateChannel(ch), "channel %q", ch)
		assert.False(seen[ch], "duplicate channel %q", ch)
		seen[ch] = true
	}
	// Exclusive channel names embed the connection index, so slots never
	// share exclusive channels.
	assert.NotEqual(
		channelsForConn("dev", 42, 10000, 2)[1],
		channelsForConn("dev", 43, 10000, 2)[1],
	)
}

// --- endpoint classification (SDK addrScheme parity, spec §2.2) ---

func TestTransportKind(t *testing.T) {
	assert := assert.New(t)
	assert.Equal("ws", transportKind("ws://127.0.0.1:9080/ws"))
	assert.Equal("ws", transportKind("wss://example.com/ws"))
	assert.Equal("ws", transportKind("http://127.0.0.1:9080/ws"))
	assert.Equal("grpc", transportKind("127.0.0.1:9090"))
	assert.Equal("grpc", transportKind("grpc://127.0.0.1:9090"))
	assert.Equal("", transportKind("quic://127.0.0.1:9443"))
	assert.Equal("", transportKind("kcp://127.0.0.1:29900"))
	assert.Equal("", transportKind("ftp://example.com"))
}

// --- flags (spec §2.2) ---

func TestParseFlagsDefaults(t *testing.T) {
	cfg, err := parseFlags([]string{})
	require.NoError(t, err)
	assert := assert.New(t)
	assert.Equal("ws://127.0.0.1:9080/ws", cfg.endpoint)
	assert.Equal(100, cfg.conns)
	assert.Equal(float64(0), cfg.ramp)
	assert.Equal(1, cfg.subPerConn)
	assert.Equal(float64(0), cfg.pubRate)
	assert.Equal(10000, cfg.roomSize)
	assert.Equal(float64(0), cfg.churn)
	assert.Equal(60*time.Second, cfg.duration)
	assert.Equal("", cfg.adminAddr)
	assert.Equal("", cfg.adminToken)
	assert.False(cfg.jsonOut)
}

func TestParseFlagsChurnRequiresAdminAddr(t *testing.T) {
	_, err := parseFlags([]string{"-churn", "20"})
	assert.Error(t, err, "churn without -admin-addr must fail")

	cfg, err := parseFlags([]string{"-churn", "20", "-admin-addr", "127.0.0.1:9091", "-admin-token", "tok"})
	require.NoError(t, err)
	assert.Equal(t, float64(20), cfg.churn)
	assert.Equal(t, "127.0.0.1:9091", cfg.adminAddr)
}

func TestParseFlagsValidation(t *testing.T) {
	assert := assert.New(t)
	_, err := parseFlags([]string{"-conns", "0"})
	assert.Error(err)
	_, err = parseFlags([]string{"-room-size", "0"})
	assert.Error(err)
	_, err = parseFlags([]string{"-sub-per-conn", "0"})
	assert.Error(err)
	_, err = parseFlags([]string{"-duration", "0s"})
	assert.Error(err)
	_, err = parseFlags([]string{"-churn", "150"})
	assert.Error(err)
	_, err = parseFlags([]string{"-namespace", "UPPER"})
	assert.Error(err)
	_, err = parseFlags([]string{"-endpoint", "quic://127.0.0.1:9443"})
	assert.Error(err, "QUIC does not participate in loadgen")
	_, err = parseFlags([]string{"-conns", "10", "-ramp", "5"})
	assert.NoError(err)
}

// --- seq gaps (spec §2.5; S1M-21: keyed per (conn, channel)) ---

func TestGapStatsAdjacentDifferences(t *testing.T) {
	g := newGapStats()

	// 1, 2, 3: contiguous, no gaps.
	g.Observe(0, "dev:loadgen.room.0", 1)
	g.Observe(0, "dev:loadgen.room.0", 2)
	g.Observe(0, "dev:loadgen.room.0", 3)
	assert.Equal(t, gapReport{}, g.snapshot())

	// 7 after 3: one adjacent difference > 1 → one gap event.
	g.Observe(0, "dev:loadgen.room.0", 7)
	got := g.snapshot()
	assert.Equal(t, uint64(1), got.Total)
	assert.Equal(t, uint64(1), got.ChannelsAffected)
	assert.Equal(t, uint64(1), got.MaxSingleChannel)

	// Backwards offsets (duplicates, replay re-delivery) never count as gaps
	// and never move the high-water mark: the next 8 is contiguous from 7.
	g.Observe(0, "dev:loadgen.room.0", 5)
	g.Observe(0, "dev:loadgen.room.0", 8)
	got = g.snapshot()
	assert.Equal(t, uint64(1), got.Total)

	// A second channel accumulates its own gaps; the aggregate counts
	// channels affected and the worst single channel.
	for i := 0; i < 4; i++ {
		g.Observe(0, "dev:loadgen.room.1", uint64(10+2*i)) // 10, 12, 14, 16: 3 gaps
	}
	got = g.snapshot()
	assert.Equal(t, uint64(4), got.Total)
	assert.Equal(t, uint64(2), got.ChannelsAffected)
	assert.Equal(t, uint64(3), got.MaxSingleChannel)
}

func TestGapStatsPerConnectionViews(t *testing.T) {
	g := newGapStats()

	// Room members receive the same channel at their own pace: each
	// receiver's own sequence is dense and per-connection ordered, so the
	// interleaving of two observers must NOT count as gaps.
	g.Observe(0, "dev:loadgen.room.0", 1)
	g.Observe(1, "dev:loadgen.room.0", 1)
	g.Observe(0, "dev:loadgen.room.0", 2)
	g.Observe(0, "dev:loadgen.room.0", 3)
	g.Observe(1, "dev:loadgen.room.0", 2)
	g.Observe(1, "dev:loadgen.room.0", 3)
	g.Observe(1, "dev:loadgen.room.0", 4)
	g.Observe(0, "dev:loadgen.room.0", 4)
	assert.Equal(t, gapReport{}, g.snapshot(),
		"interleaved receivers at different paces produce no false gaps")

	// A REAL hole on one receiver still reports: conn 1 skips 5 and 6.
	g.Observe(1, "dev:loadgen.room.0", 7)
	got := g.snapshot()
	assert.Equal(t, uint64(1), got.Total)
	assert.Equal(t, uint64(1), got.ChannelsAffected)
	assert.Equal(t, uint64(1), got.MaxSingleChannel)
}

func TestGapStatsStreamOffsetDomain(t *testing.T) {
	g := newGapStats()

	// Redis-broker offsets are stream IDs (ms « 16 | seq): adjacent deltas
	// are millions even on a healthy channel (calibration probe: ~2.1e8 per
	// 5 msg/s hop). The first jump above the threshold classifies the
	// channel as stream-offset; nothing after that counts as a gap.
	const base = uint64(1885714037681946624)
	g.Observe(0, "dev:loadgen.room.0", base)
	g.Observe(0, "dev:loadgen.room.0", base+210763776)
	g.Observe(0, "dev:loadgen.room.0", base+421527552)
	got := g.snapshot()
	assert.Equal(t, uint64(0), got.Total, "stream-ID jumps are the offset family, not holes")
	assert.Equal(t, uint64(1), got.StreamOffsetChannels)

	// A dense channel alongside keeps counting normally.
	g.Observe(1, "dev:loadgen.room.1", 1)
	g.Observe(1, "dev:loadgen.room.1", 5)
	got = g.snapshot()
	assert.Equal(t, uint64(1), got.Total)
	assert.Equal(t, uint64(1), got.ChannelsAffected)
	assert.Equal(t, uint64(1), got.StreamOffsetChannels)
}

// --- histogram buckets and percentiles (spec §2.5) ---

func TestHistogramBucketPlacement(t *testing.T) {
	h := newHistogram()
	assert := assert.New(t)

	assert.Equal(int64(histMin/time.Microsecond)*1000, h.bounds[0], "first bucket top is 10µs")
	assert.Equal(int64(histMax/time.Millisecond)*1e6, h.bounds[len(h.bounds)-1], "last bucket top is 30s")
	for i := 1; i < len(h.bounds); i++ {
		assert.Greater(h.bounds[i], h.bounds[i-1], "bounds must grow")
	}

	// 10µs sits in bucket 0; anything below too. 30s hits the last bucket;
	// beyond 30s overflows.
	assert.Equal(0, h.bucketIndex(histMin))
	assert.Equal(0, h.bucketIndex(time.Nanosecond))
	assert.Equal(len(h.bounds)-1, h.bucketIndex(histMax))
	assert.Equal(len(h.bounds), h.bucketIndex(histMax+time.Nanosecond))
}

func TestHistogramQuantileSingleBucket(t *testing.T) {
	h := newHistogram()
	for i := 0; i < 100; i++ {
		h.Observe(histMin)
	}
	snap := h.snapshot()
	assert.Equal(t, uint64(100), snap.count)
	// All samples sit in bucket 0 ([0, 10µs)); linear interpolation inside a
	// uniformly filled bucket puts p50 at half the bucket width and p90 at
	// 90% of it, while the maximum lands exactly on the upper bound.
	assert.Equal(t, 5*time.Microsecond, snap.quantile(0.5))
	assert.Equal(t, 9*time.Microsecond, snap.quantile(0.9))
	assert.Equal(t, histMin, snap.quantile(1))
}

func TestHistogramQuantileMonotonicAndBracketed(t *testing.T) {
	h := newHistogram()
	// 90 samples at 1ms, 10 at 1s, one underflow sample.
	for i := 0; i < 90; i++ {
		h.Observe(time.Millisecond)
	}
	for i := 0; i < 10; i++ {
		h.Observe(time.Second)
	}
	h.Observe(time.Microsecond)

	snap := h.snapshot()
	p50 := snap.quantile(0.5)
	p90 := snap.quantile(0.9)
	p99 := snap.quantile(0.99)
	assert.LessOrEqual(t, p50, p90)
	assert.LessOrEqual(t, p90, p99)
	// p50 must land in the 1ms population's bucket, p99 in the 1s one.
	assert.Greater(t, p50, time.Duration(0))
	assert.LessOrEqual(t, p50, 2*time.Millisecond)
	assert.GreaterOrEqual(t, p99, 500*time.Millisecond)
	assert.LessOrEqual(t, snap.quantile(1), histMax)
	// Overflow accounting for beyond-30s samples.
	h.Observe(60 * time.Second)
	assert.Equal(t, uint64(1), h.snapshot().overflow)
}

func TestHistogramEmpty(t *testing.T) {
	h := newHistogram()
	snap := h.snapshot()
	assert.Zero(t, snap.quantile(0.5))
	rep := snap.report()
	assert.Zero(t, rep.Count)
	assert.Zero(t, rep.P50Ms)
}

// --- report rendering (spec §2.5, §4: -json output must re-decode) ---

func TestReportJSONRoundTrip(t *testing.T) {
	g := newGapStats()
	g.Observe(0, "dev:loadgen.room.0", 5)

	resume := newHistogram()
	resume.Observe(40 * time.Millisecond)
	e2e := newHistogram()
	e2e.Observe(2 * time.Millisecond)

	want := &report{
		Config: reportConfig{
			Endpoint:   "ws://127.0.0.1:9080/ws",
			Namespace:  "dev",
			Conns:      50,
			Ramp:       10,
			SubPerConn: 2,
			PubRate:    20,
			RoomSize:   10,
			Churn:      20,
			DurationMs: ms(10 * time.Second),
			TokenUsed:  false,
			AdminUsed:  true,
		},
		UptimeMs:            ms(11 * time.Second),
		Rooms:               5,
		ConnsTarget:         50,
		ConnsEstablished:    50,
		ConnsActive:         49,
		ConnsFailed:         1,
		SubscriptionsTotal:  100,
		PublishesTotal:      200,
		PublishErrors:       3,
		ChurnKicks:          10,
		ChurnErrors:         0,
		ReconnectAttempts:   12,
		Reconnects:          10,
		DisconnectCodes:     map[string]uint64{"3400": 10, "3503": 1},
		DisconnectTerminal:  1,
		DisconnectResumable: 10,
		ResumeLatency:       ptrHist(resume.snapshot().report()),
		E2ELatency:          ptrHist(e2e.snapshot().report()),
		SeqGaps:             g.snapshot(),
	}

	// The -json path renders exactly this struct.
	data, err := json.Marshal(want)
	require.NoError(t, err)

	var got report
	require.NoError(t, json.Unmarshal(data, &got))
	assert.Equal(t, want.Config, got.Config)
	assert.Equal(t, want.UptimeMs, got.UptimeMs)
	assert.Equal(t, want.Rooms, got.Rooms)
	assert.Equal(t, want.ConnsEstablished, got.ConnsEstablished)
	assert.Equal(t, want.ConnsActive, got.ConnsActive)
	assert.Equal(t, want.SubscriptionsTotal, got.SubscriptionsTotal)
	assert.Equal(t, want.PublishesTotal, got.PublishesTotal)
	assert.Equal(t, want.ChurnKicks, got.ChurnKicks)
	assert.Equal(t, want.Reconnects, got.Reconnects)
	assert.Equal(t, want.ReconnectAttempts, got.ReconnectAttempts)
	assert.Equal(t, want.DisconnectCodes, got.DisconnectCodes)
	assert.Equal(t, want.DisconnectTerminal, got.DisconnectTerminal)
	assert.Equal(t, want.DisconnectResumable, got.DisconnectResumable)
	require.NotNil(t, got.ResumeLatency)
	assert.Equal(t, want.ResumeLatency.Count, got.ResumeLatency.Count)
	assert.Equal(t, want.ResumeLatency.P50Ms, got.ResumeLatency.P50Ms)
	assert.Len(t, got.ResumeLatency.Buckets, len(want.ResumeLatency.Buckets))
	require.NotNil(t, got.E2ELatency)
	assert.Equal(t, want.E2ELatency.Count, got.E2ELatency.Count)
	assert.Equal(t, want.SeqGaps, got.SeqGaps)
}

func ptrHist(h histogramReport) *histogramReport { return &h }

func TestRenderText(t *testing.T) {
	rep := &report{
		Config:              reportConfig{Endpoint: "ws://127.0.0.1:9080/ws", Namespace: "dev", RoomSize: 10000, SubPerConn: 1},
		UptimeMs:            ms(60 * time.Second),
		Rooms:               1,
		ConnsTarget:         10,
		ConnsEstablished:    10,
		ConnsActive:         10,
		SubscriptionsTotal:  10,
		PublishesTotal:      20,
		Reconnects:          2,
		ReconnectAttempts:   3,
		DisconnectCodes:     map[string]uint64{"3400": 2},
		DisconnectResumable: 2,
		ResumeLatency: ptrHist(func() histogramReport {
			h := newHistogram()
			h.Observe(5 * time.Millisecond)
			return h.snapshot().report()
		}()),
		E2ELatency: ptrHist(func() histogramReport {
			h := newHistogram()
			h.Observe(1 * time.Millisecond)
			return h.snapshot().report()
		}()),
		SeqGaps: gapReport{Total: 1, ChannelsAffected: 1, MaxSingleChannel: 1},
	}
	text := renderText(rep)
	assert.Contains(t, text, "established 10 / target 10")
	assert.Contains(t, text, "subscriptions: 10")
	assert.Contains(t, text, "reconnects: 2 (attempts 3)")
	assert.Contains(t, text, "3400=2")
	assert.Contains(t, text, "resume latency: count 1")
	assert.Contains(t, text, "seq gaps: total 1")
	assert.NotContains(t, text, "no samples")

	empty := renderText(&report{
		Config:        reportConfig{Endpoint: "x", Namespace: "dev"},
		ResumeLatency: ptrHist(newHistogram().snapshot().report()),
		E2ELatency:    ptrHist(newHistogram().snapshot().report()),
	})
	assert.Contains(t, empty, "no samples")
	assert.Contains(t, empty, "disconnect codes: none")
}

// --- disconnect code classification (spec §2.5) ---

func TestDisconnectClassification(t *testing.T) {
	assert := assert.New(t)
	terminal := 0
	resumable := 0
	for _, code := range []uint32{3400, 3515, 3516, 3500, 3009, 3503, 3514} {
		if (&messageloopgo.DisconnectError{Code: code}).Terminal() {
			terminal++
		} else {
			resumable++
		}
	}
	assert.Equal(2, terminal, "3503 and 3514 are terminal")
	assert.Equal(5, resumable, "3400/3515/3516/3500/3009 are resumable")
}
