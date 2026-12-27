package main

// Minimal Prometheus text-exposition reader for the campaign's server-side
// assertion face (design §7: frame rate, delivery rate, Redis-adjacent
// counters, recovery, redirects). The admin HTTP endpoint serves the stock
// promhttp text format; this file implements the small subset the campaign
// needs — NAME{labels} VALUE [timestamp] sample lines, '#' comment lines —
// with NO new module dependency (spec §3: zero new go.mod entries; pulling
// prometheus/client_golang into loadgen would be a dependency-face change
// and is recorded as the deliberate deviation it avoids).
//
// Only the metric-name → role mapping below knows server metric names; the
// assertion logic reads roles, never raw names (spec §2a).

import (
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// promSnapshot is one scrape: sample key → value. The key is
// `name{labels}` with the label text verbatim as served (promhttp emits a
// stable label order), so lookups are plain string operations.
type promSnapshot map[string]float64

// parsePromText parses the exposition subset: comment lines (HELP/TYPE),
// sample lines with or without labels, float values, optional trailing
// timestamp (ignored). Escaped label values (\n, \", \\) are unescaped for
// canonical comparison but the key keeps the raw text. Malformed lines are
// skipped: a campaign scrape must degrade to fewer readings, never abort
// the run.
func parsePromText(data []byte) promSnapshot {
	snap := make(promSnapshot)
	for _, raw := range strings.Split(string(data), "\n") {
		line := strings.TrimSpace(raw)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		labelStart := strings.IndexByte(line, '{')
		if labelStart >= 0 {
			// Find the closing brace of the label set: a '}' outside string
			// literals closes it (label values may contain quoted braces and
			// backslash escapes; the exposition format escapes only \, " and
			// \n inside values).
			depthEnd := -1
			inQuotes := false
			escaped := false
			for i := labelStart + 1; i < len(line); i++ {
				c := line[i]
				switch {
				case escaped:
					escaped = false
				case c == '\\':
					escaped = true
				case c == '"':
					inQuotes = !inQuotes
				case c == '}' && !inQuotes:
					depthEnd = i
				}
				if depthEnd >= 0 {
					break
				}
			}
			if depthEnd < 0 {
				continue
			}
			key := line[:depthEnd+1]
			value, ok := parsePromValue(line[depthEnd+1:])
			if !ok {
				continue
			}
			snap[key] = value
			continue
		}
		// No labels: NAME VALUE [TIMESTAMP].
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		value, err := strconv.ParseFloat(fields[1], 64)
		if err != nil {
			continue
		}
		snap[fields[0]] = value
	}
	return snap
}

// parsePromValue consumes whitespace + one float token off the tail of a
// sample line (anything after it, e.g. an OpenMetrics timestamp, ignored).
func parsePromValue(tail string) (float64, bool) {
	fields := strings.Fields(tail)
	if len(fields) == 0 {
		return 0, false
	}
	v, err := strconv.ParseFloat(fields[0], 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

// metricRole names one logical reading the campaign asserts on: the server
// metric family (exact exposed name, with the counter/histogram suffix the
// registry actually emits) and either an exact label-set selector or "" to
// sum every labeled instance of the family. This table is the only place
// server metric names appear in loadgen.
type metricRole struct {
	role string // key in the report's server_metrics block
	name string // exact metric sample name as exposed by promhttp
	// labels selects one labeled instance (e.g. `transport="ws"`); "" sums
	// all instances of the family.
	labels string
	// gauge roles are reported as level readings; counter roles additionally
	// get delta/rate columns.
	gauge bool
}

var metricRoles = []metricRole{
	{role: "connections_ws", name: "messageloop_connections_total", labels: `transport="ws"`, gauge: true},
	{role: "connections_grpc", name: "messageloop_connections_total", labels: `transport="grpc"`, gauge: true},
	{role: "subscriptions", name: "messageloop_subscriptions_total", gauge: true},
	{role: "messages_published", name: "messageloop_messages_published_total"},
	{role: "messages_delivered", name: "messageloop_messages_delivered_total"},
	{role: "delivery_failures", name: "messageloop_delivery_failures_total"},
	{role: "presence_batch_frames", name: "messageloop_presence_batch_flush_seconds_count"},
	{role: "presence_batch_events", name: "messageloop_presence_batch_events_total"},
	{role: "presence_failures", name: "messageloop_presence_failures_total"},
	{role: "broadcast_batch_frames", name: "messageloop_broadcast_batch_flush_seconds_count"},
	{role: "recovery_attempts", name: "messageloop_recovery_total"},
	{role: "recovery_truncated", name: "messageloop_recovery_truncated_total"},
	{role: "recovery_gaps", name: "messageloop_recovery_gap_total"},
	{role: "recovery_publications", name: "messageloop_recovery_publications_sum"},
	{role: "recovery_publication_attempts", name: "messageloop_recovery_publications_count"},
	{role: "live_gap_notices", name: "messageloop_live_gap_notice_total"},
	{role: "redirects_sent", name: "messageloop_redirects_sent_total"},
	{role: "orphan_sessions", name: "messageloop_cluster_orphan_sessions", gauge: true},
	{role: "dual_activation_observations", name: "messageloop_session_dual_activation_seconds_count"},
	{role: "heartbeat_idle_disconnects", name: "messageloop_heartbeat_idle_disconnects_total"},
	{role: "server_api_auth_requests", name: "messageloop_server_api_rpc_total", labels: `rpc="Authenticate"`},
	{role: "auth_cache_misses", name: "messageloop_auth_cache_misses_total"},
}

// roleReadings extracts the role table from one scrape. Labeled roles sum
// every matching instance — in a single-process scrape that is exactly one,
// and summing keeps the reading stable if the exposition carries both a
// wrapped and a plain variant.
func roleReadings(snap promSnapshot) map[string]float64 {
	out := make(map[string]float64, len(metricRoles))
	for _, r := range metricRoles {
		total := 0.0
		for k, v := range snap {
			if promKeyMatches(k, r.name, r.labels) {
				total += v
			}
		}
		out[r.role] = total
	}
	return out
}

// promKeyMatches reports whether a sample key (`name{labels}`) belongs to
// the metric family name and, when want is non-empty, carries that exact
// label assignment somewhere in its label set. Containment with boundary
// characters keeps the match order-independent: cluster deployments wrap
// every metric with an extra node_id label (cmd/server metricsRegisterer),
// so exact key equality cannot be assumed.
func promKeyMatches(key, name, want string) bool {
	if !strings.HasPrefix(key, name) {
		return false
	}
	if len(key) > len(name) && key[len(name)] != '{' {
		return false // a longer family name (count/sum suffix) is a different sample
	}
	if want == "" {
		return true
	}
	// The label we want may sit anywhere after '{' among comma-separated
	// pairs; anchor it on the pair boundary characters.
	return strings.Contains(key, "{"+want+",") ||
		strings.Contains(key, "{"+want+"}") ||
		strings.Contains(key, ","+want+",") ||
		strings.Contains(key, ","+want+"}")
}

// roleReadingDesc is one role's reading in the report: level at first/last
// scrape plus delta, mean rate and the worst single-interval rate (counter
// roles only).
type roleReadingDesc struct {
	Role        string   `json:"role"`
	First       *float64 `json:"first,omitempty"`
	Last        *float64 `json:"last,omitempty"`
	Delta       *float64 `json:"delta,omitempty"`
	RatePerS    *float64 `json:"rate_per_s,omitempty"`
	MaxRatePerS *float64 `json:"max_rate_per_s,omitempty"`
}

// metricsTracker scrapes the admin /metrics endpoint periodically and keeps
// the campaign-facing aggregates. Memory face (long-run review): it holds
// exactly two full snapshots (first, last) plus one float per role for the
// max interval rate — no per-scrape history (curves are rebuilt from the
// checkpoint lines instead).
type metricsTracker struct {
	url      string
	token    string
	interval time.Duration
	client   *http.Client

	mu          sync.Mutex
	scrapes     uint64
	firstAt     time.Time
	first, last map[string]float64
	lastReads   map[string]float64
	lastAt      time.Time
	maxRates    map[string]float64
	errors      uint64
	lastErr     string
}

func newMetricsTracker(addr, token string, interval time.Duration) *metricsTracker {
	if !strings.Contains(addr, "://") {
		addr = "http://" + addr
	}
	return &metricsTracker{
		url:       strings.TrimSuffix(addr, "/") + "/metrics",
		token:     token,
		interval:  interval,
		client:    &http.Client{Timeout: 5 * time.Second},
		lastReads: make(map[string]float64, len(metricRoles)),
		maxRates:  make(map[string]float64, len(metricRoles)),
	}
}

// scrapeNow performs one scrape and folds it into the aggregates.
func (m *metricsTracker) scrapeNow() error {
	req, err := http.NewRequest(http.MethodGet, m.url, nil)
	if err != nil {
		return err
	}
	if m.token != "" {
		req.Header.Set("Authorization", "Bearer "+m.token)
	}
	resp, err := m.client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("scrape %s: status %d", m.url, resp.StatusCode)
	}
	snap, err := readBodySnap(resp)
	if err != nil {
		return err
	}
	reads := roleReadings(snap)

	m.mu.Lock()
	defer m.mu.Unlock()
	m.scrapes++
	now := time.Now()
	if m.first == nil {
		m.first = reads
		m.firstAt = now
	}
	m.last = reads
	if !m.lastAt.IsZero() {
		dt := now.Sub(m.lastAt).Seconds()
		if dt > 0 {
			for role, v := range reads {
				if prev, ok := m.lastReads[role]; ok {
					rate := (v - prev) / dt
					if rate > m.maxRates[role] {
						m.maxRates[role] = rate
					}
				}
			}
		}
	}
	m.lastReads = reads
	m.lastAt = now
	return nil
}

// readBodySnap reads the response body and parses it (kept separate so the
// lock is never held across IO).
func readBodySnap(resp *http.Response) (promSnapshot, error) {
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	return parsePromText(body), nil
}

// loop scrapes every interval until ctx is done. A failed scrape counts as
// an error and keeps the previous aggregates — a short admin-endpoint hiccup
// must not abort a campaign.
func (m *metricsTracker) loop(done <-chan struct{}) {
	ticker := time.NewTicker(m.interval)
	defer ticker.Stop()
	// First scrape immediately so a short run still carries readings.
	if err := m.scrapeNow(); err != nil {
		m.mu.Lock()
		m.errors++
		m.lastErr = err.Error()
		m.mu.Unlock()
	}
	for {
		select {
		case <-done:
			return
		case <-ticker.C:
			if err := m.scrapeNow(); err != nil {
				m.mu.Lock()
				m.errors++
				m.lastErr = err.Error()
				m.mu.Unlock()
			}
		}
	}
}

// checkpointView is the small per-checkpoint face: the latest level readings
// plus the running interval-rate maxima.
type checkpointView struct {
	Scrapes  uint64             `json:"scrapes"`
	Errors   uint64             `json:"errors"`
	Readings map[string]float64 `json:"readings"`
	RateMax  map[string]float64 `json:"rate_max_per_s,omitempty"`
}

func (m *metricsTracker) checkpoint() checkpointView {
	m.mu.Lock()
	defer m.mu.Unlock()
	view := checkpointView{
		Scrapes:  m.scrapes,
		Errors:   m.errors,
		Readings: copyFloats(m.lastReads),
	}
	if len(m.maxRates) > 0 {
		view.RateMax = copyFloats(m.maxRates)
	}
	return view
}

// report renders the final server-metrics block: per-role readings from the
// first and last successful scrape.
func (m *metricsTracker) report() metricsReport {
	m.mu.Lock()
	defer m.mu.Unlock()
	rep := metricsReport{Scrapes: m.scrapes, Errors: m.errors, LastError: m.lastErr}
	readings := make([]roleReadingDesc, 0, len(metricRoles))
	for _, r := range metricRoles {
		desc := roleReadingDesc{Role: r.role}
		if m.first != nil {
			v := m.first[r.role]
			desc.First = &v
		}
		if m.last != nil {
			v := m.last[r.role]
			desc.Last = &v
			if m.first != nil {
				d := m.last[r.role] - m.first[r.role]
				desc.Delta = &d
				if span := m.lastAt.Sub(m.firstAt).Seconds(); !r.gauge && span > 0 {
					rate := d / span
					desc.RatePerS = &rate
				}
			}
		}
		if mr, ok := m.maxRates[r.role]; ok && mr > 0 {
			v := mr
			desc.MaxRatePerS = &v
		}
		readings = append(readings, desc)
	}
	sort.Slice(readings, func(i, j int) bool { return readings[i].Role < readings[j].Role })
	rep.Readings = readings
	return rep
}

// metricsReport is the JSON face embedded in the final report.
type metricsReport struct {
	Scrapes   uint64            `json:"scrapes"`
	Errors    uint64            `json:"errors"`
	LastError string            `json:"last_error,omitempty"`
	Readings  []roleReadingDesc `json:"readings"`
}

func copyFloats(in map[string]float64) map[string]float64 {
	out := make(map[string]float64, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}
