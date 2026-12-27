package main

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Sample text in the exact shape promhttp serves (comment lines, labeled and
// unlabeled samples, NaN, timestamps) — the fixture doubles as documentation
// of the supported subset (spec §4: 样例文本→读数).
const samplePromText = `# HELP messageloop_connections_total Current number of active client connections.
# TYPE messageloop_connections_total gauge
messageloop_connections_total{transport="grpc"} 0
messageloop_connections_total{transport="ws"} 1234
# TYPE messageloop_subscriptions_total gauge
messageloop_subscriptions_total 2468
# TYPE messageloop_messages_published_total counter
messageloop_messages_published_total 100.5 1700000000000
# TYPE messageloop_presence_batch_flush_seconds histogram
messageloop_presence_batch_flush_seconds_bucket{trigger="window",le="0.005"} 1
messageloop_presence_batch_flush_seconds_bucket{trigger="window",le="+Inf"} 9
messageloop_presence_batch_flush_seconds_sum{trigger="window"} 0.02
messageloop_presence_batch_flush_seconds_count{trigger="window"} 9
messageloop_presence_batch_flush_seconds_count{trigger="size"} 3
# TYPE messageloop_cluster_orphan_sessions gauge
messageloop_cluster_orphan_sessions 0
# TYPE messageloop_redirects_sent_total counter
messageloop_redirects_sent_total{reason="drain"} 42
messageloop_redirects_sent_total{reason="wrong_cell"} 7
go_goroutines 55
go_info{version="go1.22"} 1
malformed_line_without_value
broken{labels="unclosed 12.5
messageloop_nan_metric NaN
`

func TestParsePromText(t *testing.T) {
	assert := assert.New(t)
	snap := parsePromText([]byte(samplePromText))

	assert.Equal(1234.0, snap[`messageloop_connections_total{transport="ws"}`])
	assert.Equal(0.0, snap[`messageloop_connections_total{transport="grpc"}`])
	assert.Equal(2468.0, snap["messageloop_subscriptions_total"])
	assert.Equal(100.5, snap["messageloop_messages_published_total"], "trailing timestamp ignored")
	assert.Equal(9.0, snap[`messageloop_presence_batch_flush_seconds_count{trigger="window"}`])
	assert.Equal(3.0, snap[`messageloop_presence_batch_flush_seconds_count{trigger="size"}`])
	assert.Equal(42.0, snap[`messageloop_redirects_sent_total{reason="drain"}`])
	assert.Equal(55.0, snap["go_goroutines"])
	assert.Equal(1.0, snap[`go_info{version="go1.22"}`])
	assert.True(math.IsNaN(snap["messageloop_nan_metric"]), "NaN parses as NaN")

	_, ok := snap[`messageloop_presence_batch_flush_seconds_bucket{trigger="window",le="+Inf"}`]
	assert.True(ok, "bucket lines parse too (role extraction just ignores them)")
	_, ok = snap["broken"]
	assert.False(ok, "unclosed label braces are skipped")
	_, ok = snap["malformed_line_without_value"]
	assert.False(ok, "valueless lines are skipped")
}

func TestParsePromTextEscapesAndBraces(t *testing.T) {
	assert := assert.New(t)
	snap := parsePromText([]byte(
		`weird{ch="a\"}b",k2="x"} 5` + "\n" +
			`weird2{v="line\nbreak"} 6` + "\n"))
	assert.Equal(5.0, snap[`weird{ch="a\"}b",k2="x"}`], "quoted closing brace does not end the label set")
	assert.Equal(6.0, snap[`weird2{v="line\nbreak"}`])
}

func TestRoleReadingsSumsFamilyAndSelectsLabels(t *testing.T) {
	snap := parsePromText([]byte(samplePromText))
	reads := roleReadings(snap)
	assert := assert.New(t)

	assert.Equal(1234.0, reads["connections_ws"])
	assert.Equal(0.0, reads["connections_grpc"])
	assert.Equal(12.0, reads["presence_batch_frames"], "sums every flush trigger")
	assert.Equal(49.0, reads["redirects_sent"], "sums every reason")
	assert.Equal(0.0, reads["orphan_sessions"])
	assert.Equal(100.5, reads["messages_published"])

	// Roles absent from the scrape read as zero, never missing keys.
	v, ok := reads["recovery_attempts"]
	assert.True(ok)
	assert.Equal(0.0, v)
}

func TestRoleReadingsNodeIDWrappedLabels(t *testing.T) {
	// Cluster deployments wrap every metric with node_id (cmd/server
	// metricsRegisterer), so labeled roles must match by containment, not
	// exact key.
	snap := parsePromText([]byte(
		`messageloop_connections_total{node_id="campaign-a",transport="ws"} 700` + "\n" +
			`messageloop_connections_total{node_id="campaign-a",transport="grpc"} 12` + "\n" +
			`messageloop_server_api_rpc_total{node_id="campaign-a",rpc="Authenticate"} 33` + "\n" +
			`messageloop_connections_total{transport="ws"} 5` + "\n"))
	reads := roleReadings(snap)
	assert := assert.New(t)
	assert.Equal(705.0, reads["connections_ws"], "sums the wrapped and plain instances")
	assert.Equal(12.0, reads["connections_grpc"])
	assert.Equal(33.0, reads["server_api_auth_requests"])
}

func TestMetricsTrackerAggregate(t *testing.T) {
	// scrapeNow is IO; the aggregate fold is tested through the report path
	// with two hand-fed snapshots by driving the loop body logic directly.
	m := newMetricsTracker("127.0.0.1:18080", "", metricsScrapeInterval)
	assert.Equal(t, "http://127.0.0.1:18080/metrics", m.url)
	m2 := newMetricsTracker("http://127.0.0.1:18080/", "", metricsScrapeInterval)
	assert.Equal(t, "http://127.0.0.1:18080/metrics", m2.url, "scheme and trailing slash normalized")

	first := roleReadings(parsePromText([]byte(samplePromText)))
	secondText := `messageloop_connections_total{transport="ws"} 2000
messageloop_messages_published_total 300.5
messageloop_presence_batch_flush_seconds_count{trigger="window"} 109
`
	second := roleReadings(parsePromText([]byte(secondText)))

	m.mu.Lock()
	m.scrapes = 2
	m.first = first
	m.firstAt = firstAtFixture
	m.last = second
	m.lastReads = second
	m.lastAt = lastAtFixture
	m.maxRates["presence_batch_frames"] = 25.0
	m.mu.Unlock()

	rep := m.report()
	assert.Equal(t, uint64(2), rep.Scrapes)
	byRole := make(map[string]roleReadingDesc, len(rep.Readings))
	for _, rd := range rep.Readings {
		byRole[rd.Role] = rd
	}
	ws := byRole["connections_ws"]
	require.NotNil(t, ws.First)
	require.NotNil(t, ws.Last)
	assert.Equal(t, 1234.0, *ws.First)
	assert.Equal(t, 2000.0, *ws.Last)
	assert.Nil(t, ws.RatePerS, "gauge roles carry no rate")
	pub := byRole["messages_published"]
	require.NotNil(t, pub.RatePerS)
	assert.Equal(t, 20.0, *pub.RatePerS, "(300.5-100.5) over the 10s fixture span")
	frames := byRole["presence_batch_frames"]
	require.NotNil(t, frames.MaxRatePerS)
	assert.Equal(t, 25.0, *frames.MaxRatePerS)

	view := m.checkpoint()
	assert.Equal(t, 2000.0, view.Readings["connections_ws"])
	assert.Equal(t, 25.0, view.RateMax["presence_batch_frames"])
}

// Fixed wall-clock anchors for the aggregate test (2026-12-27T00:00:00Z and
// +10s).
var (
	firstAtFixture = time.Unix(1766793600, 0)
	lastAtFixture  = time.Unix(1766793610, 0)
)
