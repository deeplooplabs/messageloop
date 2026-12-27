package main

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// --- checkpoint rendering (spec §4: checkpoint 行渲染) ---

func TestRenderCheckpointLine(t *testing.T) {
	c := checkpointLine{
		Kind:              "checkpoint",
		WallUnixMs:        1766793600000,
		UptimeMs:          ms(30 * time.Second),
		ConnsTarget:       1000,
		ConnsEstablished:  1000,
		ConnsActive:       987,
		ReceivedTotal:     5555,
		PublishesTotal:    600,
		PublishErrors:     1,
		Reconnects:        13,
		ReconnectAttempts: 14,
		DisconnectCodes:   map[string]uint64{"3400": 13},
		ResumeCount:       13,
		ResumeP50Ms:       12.5,
		ResumeP99Ms:       90,
		E2ECount:          5555,
		E2EP99Ms:          3.5,
		SeqGaps:           gapReport{Total: 0},
		Presence:          presenceReport{Joins: 10, Leaves: 10},
		Server:            checkpointView{Scrapes: 6, Readings: map[string]float64{"connections_ws": 1000}},
	}

	line := renderCheckpointLine(c)
	// One line, JSON, re-decodes into the same shape.
	assert.NotContains(t, line, "\n")
	var got checkpointLine
	require.NoError(t, json.Unmarshal([]byte(line), &got))
	assert.Equal(t, c, got)
	assert.Equal(t, "checkpoint", got.Kind)
	assert.Equal(t, uint64(1000), got.ConnsEstablished)
	assert.Equal(t, uint64(13), got.ResumeCount)
	assert.Equal(t, 90.0, got.ResumeP99Ms)
}

func TestRenderCheckpointText(t *testing.T) {
	c := checkpointLine{
		UptimeMs:         ms(45 * time.Second),
		ConnsEstablished: 500,
		ConnsActive:      500,
		ReceivedTotal:    1234,
		PublishesTotal:   100,
		Reconnects:       2,
		DisconnectCodes:  map[string]uint64{"3400": 2},
		ResumeP99Ms:      42.5,
		E2EP99Ms:         1.25,
	}
	text := renderCheckpointText(c)
	assert.Contains(t, text, "checkpoint @45s")
	assert.Contains(t, text, "est 500 act 500 recv 1234 pub 100 recon 2")
	assert.Contains(t, text, "3400=2")
	assert.Contains(t, text, "resume p99 42.5ms")
}

func TestRenderEventLine(t *testing.T) {
	ev := loadgenEvent{Kind: "annotate", WallUnixMs: 1766793600000, UptimeMs: 1000, Label: "node-a killed"}
	line := renderEventLine(ev)
	assert.NotContains(t, line, "\n")
	var wrapper struct {
		Event loadgenEvent `json:"loadgen_event"`
	}
	require.NoError(t, json.Unmarshal([]byte(line), &wrapper))
	assert.Equal(t, ev, wrapper.Event)
}

// --- endpoints list (spec §2a: 多端点分派) ---

func TestParseEndpointList(t *testing.T) {
	assert := assert.New(t)

	// Empty raw: single-endpoint form.
	list, err := parseEndpointList("ws://h1/ws", "")
	assert.NoError(err)
	assert.Equal([]string{"ws://h1/ws"}, list)

	list, err = parseEndpointList("ws://h1/ws", "ws://h1/ws, ws://h2/ws")
	assert.NoError(err)
	assert.Equal([]string{"ws://h1/ws", "ws://h2/ws"}, list)

	list, err = parseEndpointList("127.0.0.1:9090", "127.0.0.1:9090,127.0.0.1:19190")
	assert.NoError(err, "bare host:port gRPC entries classify")
	assert.Equal([]string{"127.0.0.1:9090", "127.0.0.1:19190"}, list)

	_, err = parseEndpointList("ws://h1/ws", "ws://h1/ws,quic://h2")
	assert.Error(err, "unclassifiable entries are refused")
	_, err = parseEndpointList("ws://h1/ws", "ws://h1/ws,127.0.0.1:9090")
	assert.Error(err, "mixed ws/gRPC lists are refused")
	_, err = parseEndpointList("ws://h1/ws", "ws://h1/ws,ws://h1/ws")
	assert.Error(err, "duplicate entries are refused")
	_, err = parseEndpointList("ws://h1/ws", "ws://h1/ws,")
	assert.Error(err, "empty entries are refused")
}

func TestEndpointForRoundRobin(t *testing.T) {
	g := &loadgen{cfg: config{endpoint: "ws://h1/ws", endpointList: []string{"ws://h1/ws", "ws://h2/ws", "ws://h3/ws"}}}
	assert := assert.New(t)
	assert.Equal("ws://h1/ws", g.endpointFor(0))
	assert.Equal("ws://h2/ws", g.endpointFor(1))
	assert.Equal("ws://h3/ws", g.endpointFor(2))
	assert.Equal("ws://h1/ws", g.endpointFor(3), "wraps")
	single := &loadgen{cfg: config{endpoint: "ws://h1/ws", endpointList: []string{"ws://h1/ws"}}}
	assert.Equal("ws://h1/ws", single.endpointFor(7))
}

// --- flag validation for the new keys ---

func TestParseFlagsNewKeys(t *testing.T) {
	assert := assert.New(t)
	cfg, err := parseFlags([]string{
		"-endpoints", "ws://a/ws,ws://b/ws",
		"-metrics-addr", "127.0.0.1:18080",
		"-metrics-token", "tok",
		"-checkpoint", "5s",
	})
	require.NoError(t, err)
	assert.Equal([]string{"ws://a/ws", "ws://b/ws"}, cfg.endpointList)
	assert.Equal("127.0.0.1:18080", cfg.metricsAddr)
	assert.Equal("tok", cfg.metricsToken)
	assert.Equal(5*time.Second, cfg.checkpoint)

	_, err = parseFlags([]string{"-checkpoint", "-5s"})
	assert.Error(err, "negative checkpoint is refused")
	_, err = parseFlags([]string{"-endpoints", "ws://a/ws,ftp://b"})
	assert.Error(err)
}
