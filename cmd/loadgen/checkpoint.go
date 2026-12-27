package main

// Periodic checkpoint (spec §2a): every -checkpoint interval the running
// aggregate state is rendered as ONE self-contained JSON line on stdout and
// appended to the report's checkpoint array. A crashed 24 h run keeps
// everything up to the last line (the anti-loss floor), and the lines
// reconstruct drift curves over time. Each line embeds the current server
// metrics readings so client and server views share one timeline.

import (
	"encoding/json"
	"fmt"
	"time"
)

// checkpointLine is one progressive snapshot. Every field is a cumulative
// value since run start (deltas are computed by the consumer); a line plus
// its predecessor is enough to plot any window.
type checkpointLine struct {
	Kind              string            `json:"kind"` // always "checkpoint"
	WallUnixMs        int64             `json:"wall_unix_ms"`
	UptimeMs          float64           `json:"uptime_ms"`
	ConnsTarget       int               `json:"conns_target"`
	ConnsEstablished  uint64            `json:"conns_established"`
	ConnsActive       uint64            `json:"conns_active"`
	ReceivedTotal     uint64            `json:"received_total"`
	PublishesTotal    uint64            `json:"publishes_total"`
	PublishErrors     uint64            `json:"publish_errors"`
	Reconnects        uint64            `json:"reconnects"`
	ReconnectAttempts uint64            `json:"reconnect_attempts"`
	DisconnectCodes   map[string]uint64 `json:"disconnect_codes"`
	ResumeCount       uint64            `json:"resume_count"`
	ResumeP50Ms       float64           `json:"resume_p50_ms"`
	ResumeP99Ms       float64           `json:"resume_p99_ms"`
	E2ECount          uint64            `json:"e2e_count"`
	E2EP50Ms          float64           `json:"e2e_p50_ms"`
	E2EP99Ms          float64           `json:"e2e_p99_ms"`
	SeqGaps           gapReport         `json:"seq_gaps"`
	Presence          presenceReport    `json:"presence"`
	Server            checkpointView    `json:"server_metrics"`
}

// renderCheckpointLine renders the one-line JSON form written to stdout.
func renderCheckpointLine(c checkpointLine) string {
	data, err := json.Marshal(c)
	if err != nil {
		return fmt.Sprintf(`{"kind":"checkpoint","marshal_error":%q}`, err.Error())
	}
	return string(data)
}

// renderCheckpointText renders the human-readable companion line for the
// text report mode.
func renderCheckpointText(c checkpointLine) string {
	return fmt.Sprintf("checkpoint @%.0fs: est %d act %d recv %d pub %d recon %d codes %s resume p99 %.1fms e2e p99 %.1fms gaps %d",
		c.UptimeMs/1000, c.ConnsEstablished, c.ConnsActive, c.ReceivedTotal, c.PublishesTotal,
		c.Reconnects, formatCodes(c.DisconnectCodes), c.ResumeP99Ms, c.E2EP99Ms, c.SeqGaps.Total)
}

// checkpointNow captures the current stats state. server may be nil (no
// -metrics-addr); active is the still-connected count sampled by the caller.
func (g *loadgen) checkpointNow(active uint64) checkpointLine {
	resume := g.stats.resume.snapshot()
	e2e := g.stats.e2e.snapshot()

	c := checkpointLine{
		Kind:              "checkpoint",
		WallUnixMs:        time.Now().UnixMilli(),
		UptimeMs:          ms(time.Since(g.start)),
		ConnsTarget:       g.cfg.conns,
		ConnsEstablished:  g.stats.established.Load(),
		ConnsActive:       active,
		ReceivedTotal:     g.stats.received.Load(),
		PublishesTotal:    g.stats.publishes.Load(),
		PublishErrors:     g.stats.publishErrors.Load(),
		Reconnects:        g.stats.reconnects.Load(),
		ReconnectAttempts: g.stats.reconnectAttempts.Load(),
		DisconnectCodes:   g.stats.codesSnapshot(),
		ResumeCount:       resume.count,
		ResumeP50Ms:       ms(resume.quantile(0.5)),
		ResumeP99Ms:       ms(resume.quantile(0.99)),
		E2ECount:          e2e.count,
		E2EP50Ms:          ms(e2e.quantile(0.5)),
		E2EP99Ms:          ms(e2e.quantile(0.99)),
		SeqGaps:           g.stats.gaps.snapshot(),
		Presence:          g.stats.presence.snapshot(false),
	}
	if g.metrics != nil {
		c.Server = g.metrics.checkpoint()
	}
	return c
}
