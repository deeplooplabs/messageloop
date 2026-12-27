package main

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/deeplooplabs/messageloop/internal/config"
)

// captureSlog swaps the default slog logger for a recording one until the
// test ends (log.WarnContext routes to slog.Default when the context carries
// no logger). Package tests run serially, so the global swap is safe.
func captureSlog(t *testing.T) *cellCaptureHandler {
	t.Helper()
	h := &cellCaptureHandler{}
	prev := slog.Default()
	slog.SetDefault(slog.New(h))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return h
}

type cellCaptureHandler struct {
	mu      sync.Mutex
	records []slog.Record
}

func (h *cellCaptureHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *cellCaptureHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.records = append(h.records, r.Clone())
	return nil
}

func (h *cellCaptureHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h *cellCaptureHandler) WithGroup(string) slog.Handler      { return h }

// find returns the first record at level whose message contains substr.
func (h *cellCaptureHandler) find(level slog.Level, msgSubstr string) (slog.Record, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, r := range h.records {
		if r.Level == level && strings.Contains(r.Message, msgSubstr) {
			return r, true
		}
	}
	return slog.Record{}, false
}

func cellWarningConfig(cellID string, cells []config.CellConfig) *config.Config {
	cfg := &config.Config{}
	cfg.Cluster.CellID = cellID
	cfg.Cluster.Cells = cells
	return cfg
}

// TestWarnCellRoutingConfig_MissingOwnEntry pins the S1M-19 startup warning
// (design §3.6:399): a cell table without this process's own cell id warns
// (never refuses — cross-process consistency is unverifiable), naming the
// own id and the configured cells.
func TestWarnCellRoutingConfig_MissingOwnEntry(t *testing.T) {
	h := captureSlog(t)
	warnCellRoutingConfig(cellWarningConfig("cell-x", []config.CellConfig{
		{CellID: "cell-a", Namespaces: []string{"alpha"}},
		{CellID: "cell-b", Namespaces: []string{"beta"}},
	}))
	rec, ok := h.find(slog.LevelWarn, "cluster.cells does not contain this cell's id")
	require.True(t, ok, "the missing-own-entry warning must fire")
	attrs := map[string]string{}
	rec.Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = a.Value.String()
		return true
	})
	assert.Equal(t, "cell-x", attrs["cell_id"])
	assert.Equal(t, "cell-a,cell-b", attrs["configured_cells"])
}

// TestWarnCellRoutingConfig_OwnEntryAndEmptyTable pin the quiet forms: a
// table containing the own id warns nothing, and a table-less deployment (the
// rollback form) warns nothing.
func TestWarnCellRoutingConfig_OwnEntryAndEmptyTable(t *testing.T) {
	h := captureSlog(t)

	// Own id present.
	warnCellRoutingConfig(cellWarningConfig("cell-a", []config.CellConfig{
		{CellID: "cell-a", Namespaces: []string{"alpha"}},
		{CellID: "cell-b", Namespaces: []string{"beta"}},
	}))
	// Empty table.
	warnCellRoutingConfig(cellWarningConfig("cell-a", nil))

	_, ok := h.find(slog.LevelWarn, "cluster.cells")
	assert.False(t, ok, "no warning may fire when the own id is present or the table is empty")
}

// TestWarnCellRoutingConfig_DefaultCellID pins the identity resolution in the
// warning path: a blank cluster.cell_id resolves to DefaultCellID before the
// membership check.
func TestWarnCellRoutingConfig_DefaultCellID(t *testing.T) {
	h := captureSlog(t)
	warnCellRoutingConfig(cellWarningConfig("", []config.CellConfig{
		{CellID: "cell-a", Namespaces: []string{"alpha"}},
	}))
	rec, ok := h.find(slog.LevelWarn, "cluster.cells does not contain this cell's id")
	require.True(t, ok)
	attrs := map[string]string{}
	rec.Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = a.Value.String()
		return true
	})
	assert.Equal(t, config.DefaultCellID, attrs["cell_id"])
}
