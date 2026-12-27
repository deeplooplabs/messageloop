package log

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
)

// captureHandler is a slog.Handler test double. Clones produced by WithAttrs
// share one sink, so every record — whether emitted through the root handler
// or through a With-derived logger — is captured, together with the with-
// prefixed attrs accumulated on the handler instance that received it.
type captureHandler struct {
	base []slog.Attr
	sink *captureSink
}

type captureSink struct {
	mu      sync.Mutex
	records []capturedRecord
}

type capturedRecord struct {
	base   []slog.Attr
	record slog.Record
}

func newCaptureHandler() *captureHandler {
	return &captureHandler{sink: &captureSink{}}
}

func (h *captureHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *captureHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	clone := &captureHandler{
		base: append(append([]slog.Attr{}, h.base...), attrs...),
		sink: h.sink,
	}
	return clone
}

func (h *captureHandler) WithGroup(string) slog.Handler { return h }

func (h *captureHandler) Handle(_ context.Context, r slog.Record) error {
	h.sink.mu.Lock()
	defer h.sink.mu.Unlock()
	h.sink.records = append(h.sink.records, capturedRecord{
		base:   append([]slog.Attr{}, h.base...),
		record: r.Clone(),
	})
	return nil
}

func (h *captureHandler) snapshot() []capturedRecord {
	h.sink.mu.Lock()
	defer h.sink.mu.Unlock()
	return append([]capturedRecord{}, h.sink.records...)
}

func (h *captureHandler) reset() {
	h.sink.mu.Lock()
	defer h.sink.mu.Unlock()
	h.sink.records = nil
}

// allAttrs returns the record's attrs preceded by the with-prefixed attrs of
// the handler instance that handled it, mirroring slog's emission order.
func (c capturedRecord) allAttrs() []slog.Attr {
	attrs := append([]slog.Attr{}, c.base...)
	c.record.Attrs(func(a slog.Attr) bool {
		attrs = append(attrs, a)
		return true
	})
	return attrs
}

func assertAttrsEqual(t *testing.T, got, want []slog.Attr) bool {
	t.Helper()
	if !assert.Len(t, got, len(want), "attrs mismatch:\n got: %v\nwant: %v", got, want) {
		return false
	}
	for i := range want {
		if !assert.True(t, got[i].Equal(want[i]), "attr[%d]: got %v, want %v", i, got[i], want[i]) {
			return false
		}
	}
	return true
}

func frameOf(pc uintptr) (runtime.Frame, bool) {
	frame, _ := runtime.CallersFrames([]uintptr{pc}).Next()
	return frame, frame.PC != 0
}

func TestFromContextFallsBackToDefault(t *testing.T) {
	previous := slog.Default()
	handler := newCaptureHandler()
	slog.SetDefault(slog.New(handler))
	t.Cleanup(func() { slog.SetDefault(previous) })

	ctx := context.Background()

	// No logger stored in the context: the default logger comes back as-is.
	assert.Same(t, slog.Default(), FromContext(ctx))

	// Logging through a bare context reaches the default handler.
	InfoContext(ctx, "fallback probe")
	records := handler.snapshot()
	if assert.Len(t, records, 1) {
		assert.Equal(t, slog.LevelInfo, records[0].record.Level)
		assert.Equal(t, "fallback probe", records[0].record.Message)
		assertAttrsEqual(t, records[0].allAttrs(), nil)
	}

	// kwargs passed to FromContext are layered onto the default logger.
	logger := FromContext(ctx, "k", "v")
	logger.Info("layered probe")
	records = handler.snapshot()
	if assert.Len(t, records, 2) {
		assertAttrsEqual(t, records[1].allAttrs(), []slog.Attr{slog.String("k", "v")})
	}
}

func TestContextInjectsLogger(t *testing.T) {
	handler := newCaptureHandler()
	logger := slog.New(handler)
	ctx := context.Background()

	ctx = Context(ctx, logger, "k1", "v1")
	stored := FromContext(ctx)
	assert.NotNil(t, stored)
	// The shim stores logger.With(kwargs), a derived logger, not the original.
	assert.NotSame(t, logger, stored)
	// Retrieval from the same context is stable.
	assert.Same(t, stored, FromContext(ctx))

	// Emissions through the context land in the injected handler with the
	// stored kwargs as with-prefixed attrs.
	InfoContext(ctx, "probe")
	records := handler.snapshot()
	if assert.Len(t, records, 1) {
		assert.Equal(t, "probe", records[0].record.Message)
		assertAttrsEqual(t, records[0].allAttrs(), []slog.Attr{slog.String("k1", "v1")})
	}
}

func TestKwargsLayering(t *testing.T) {
	tests := []struct {
		name       string
		build      func(ctx context.Context, logger *slog.Logger) context.Context
		fromKwargs []any
		want       []slog.Attr
	}{
		{
			name:  "bare context falls back to default logger",
			build: func(ctx context.Context, _ *slog.Logger) context.Context { return ctx },
			want:  nil,
		},
		{
			name: "WithContext on bare context layers onto default",
			build: func(ctx context.Context, _ *slog.Logger) context.Context {
				return WithContext(ctx, "k", "v")
			},
			want: []slog.Attr{slog.String("k", "v")},
		},
		{
			name: "Context stores injected kwargs",
			build: func(ctx context.Context, logger *slog.Logger) context.Context {
				return Context(ctx, logger, "k1", "v1")
			},
			want: []slog.Attr{slog.String("k1", "v1")},
		},
		{
			name: "WithContext stacks on top of stored kwargs",
			build: func(ctx context.Context, logger *slog.Logger) context.Context {
				return WithContext(Context(ctx, logger, "k1", "v1"), "k2", "v2")
			},
			want: []slog.Attr{slog.String("k1", "v1"), slog.String("k2", "v2")},
		},
		{
			name: "FromContext kwargs append to stored kwargs",
			build: func(ctx context.Context, logger *slog.Logger) context.Context {
				return Context(ctx, logger, "k1", "v1")
			},
			fromKwargs: []any{"k3", "v3"},
			want:       []slog.Attr{slog.String("k1", "v1"), slog.String("k3", "v3")},
		},
	}

	// The bare-context cases fall back to slog.Default(), so the default
	// logger must route into the capture handler for this test.
	handler := newCaptureHandler()
	previous := slog.Default()
	slog.SetDefault(slog.New(handler))
	t.Cleanup(func() { slog.SetDefault(previous) })

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler.reset()
			ctx := tt.build(context.Background(), slog.New(handler))

			logger := FromContext(ctx, tt.fromKwargs...)
			logger.Info("probe")

			records := handler.snapshot()
			if assert.Len(t, records, 1) {
				assert.Equal(t, "probe", records[0].record.Message)
				assertAttrsEqual(t, records[0].allAttrs(), tt.want)
			}
		})
	}
}

func TestErrorContextErrHandling(t *testing.T) {
	tests := []struct {
		name      string
		err       error
		args      []any
		wantAttrs []slog.Attr
	}{
		{
			name:      "nil err becomes <nil> string",
			wantAttrs: []slog.Attr{slog.String("error", "<nil>")},
		},
		{
			name:      "non-nil err becomes its message",
			err:       errors.New("boom"),
			wantAttrs: []slog.Attr{slog.String("error", "boom")},
		},
		{
			name:      "caller args come before the nil err attr",
			args:      []any{"extra", 1},
			wantAttrs: []slog.Attr{slog.Int("extra", 1), slog.String("error", "<nil>")},
		},
		{
			name:      "caller args come before the err attr",
			err:       errors.New("boom"),
			args:      []any{"extra", 1},
			wantAttrs: []slog.Attr{slog.Int("extra", 1), slog.String("error", "boom")},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler := newCaptureHandler()
			ctx := Context(context.Background(), slog.New(handler))

			ErrorContext(ctx, "msg", tt.err, tt.args...)

			records := handler.snapshot()
			if assert.Len(t, records, 1) {
				assert.Equal(t, slog.LevelError, records[0].record.Level)
				assert.Equal(t, "msg", records[0].record.Message)
				assertAttrsEqual(t, records[0].allAttrs(), tt.wantAttrs)
			}
		})
	}
}

func TestLogEnabledGate(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn}))
	ctx := Context(context.Background(), logger)

	// Below the handler's level the shim drops the record before Handle.
	DebugContext(ctx, "debug msg")
	InfoContext(ctx, "info msg")
	assert.Empty(t, buf.String())

	WarnContext(ctx, "warn msg")
	ErrorContext(ctx, "error msg", nil)
	out := buf.String()
	assert.Contains(t, out, "warn msg")
	assert.Contains(t, out, "error msg")
	assert.NotContains(t, out, "debug msg")
	assert.NotContains(t, out, "info msg")
}

func callDebugContext(ctx context.Context) { DebugContext(ctx, "m") }
func callInfoContext(ctx context.Context)  { InfoContext(ctx, "m") }
func callWarnContext(ctx context.Context)  { WarnContext(ctx, "m") }
func callErrorContext(ctx context.Context) { ErrorContext(ctx, "m", nil) }

func TestLogCallerPCAttribution(t *testing.T) {
	_, thisFile, _, _ := runtime.Caller(0)

	tests := []struct {
		name       string
		call       func(context.Context)
		wantCaller string // suffix of the function that must own record.PC
	}{
		{name: "debug", call: callDebugContext, wantCaller: ".callDebugContext"},
		{name: "info", call: callInfoContext, wantCaller: ".callInfoContext"},
		{name: "warn", call: callWarnContext, wantCaller: ".callWarnContext"},
		{name: "error", call: callErrorContext, wantCaller: ".callErrorContext"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler := newCaptureHandler()
			ctx := Context(context.Background(), slog.New(handler))

			tt.call(ctx)

			records := handler.snapshot()
			if assert.Len(t, records, 1) {
				frame, ok := frameOf(records[0].record.PC)
				if assert.True(t, ok) {
					assert.Equal(t, thisFile, frame.File)
					// runtime.Callers(3) skips [runtime.Callers, log, the
					// wrapper], so record.PC belongs to the wrapper's caller.
					assert.True(t, strings.HasSuffix(frame.Function, tt.wantCaller),
						"record.PC must belong to the caller of the wrapper, got %s", frame.Function)
				}
			}
		})
	}

	// A direct call from the test function itself: record.PC is this test.
	handler := newCaptureHandler()
	ctx := Context(context.Background(), slog.New(handler))
	InfoContext(ctx, "direct")
	records := handler.snapshot()
	if assert.Len(t, records, 1) {
		frame, ok := frameOf(records[0].record.PC)
		if assert.True(t, ok) {
			assert.Equal(t, thisFile, frame.File)
			assert.True(t, strings.Contains(frame.Function, "TestLogCallerPCAttribution"),
				"record.PC must belong to the test function, got %s", frame.Function)
		}
	}
}
