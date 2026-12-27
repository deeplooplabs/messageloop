// Package log is a bridge shim for the lynx-to-igniti migration (decision D2:
// shim first, zero behavior change). It replicates the context.go of
// github.com/lynxland/x/log@v0.2.0 byte-for-byte, so call sites keep identical
// semantics while the repository swaps its imports from the external package
// to this one. The recorded tech debt and the follow-up constructor-injection
// design are described in
// docs/design/2026-12-27-lynx-to-igniti-migration.md §6.1.
package log

import (
	"context"
	"log/slog"
	"runtime"
	"time"
)

var logKey struct{}

func WithContext(ctx context.Context, kwargs ...interface{}) context.Context {
	logger := FromContext(ctx)
	return Context(ctx, logger, kwargs...)
}

func Context(ctx context.Context, logger *slog.Logger, kwargs ...interface{}) context.Context {
	logger = logger.With(kwargs...)
	return context.WithValue(ctx, logKey, logger) //nolint:staticcheck // SA1029: byte-for-byte copy of lynxland/x/log@v0.2.0 (MIG-M1 D2); key type redesign is §6.1 tech debt
}

func FromContext(ctx context.Context, kwargs ...interface{}) *slog.Logger {
	logger, ok := ctx.Value(logKey).(*slog.Logger)
	if !ok {
		logger = slog.Default()
	}
	if len(kwargs) == 0 {
		return logger
	}
	return logger.With(kwargs...)
}

func DebugContext(ctx context.Context, msg string, args ...any) {
	log(ctx, slog.LevelDebug, msg, args...)
}

func log(ctx context.Context, level slog.Level, msg string, args ...any) {
	logger := FromContext(ctx)
	if !logger.Enabled(ctx, level) {
		return
	}
	var pc uintptr
	var pcs [1]uintptr
	// skip [runtime.Callers, this function, this function's caller]
	runtime.Callers(3, pcs[:])
	pc = pcs[0]
	r := slog.NewRecord(time.Now(), level, msg, pc)
	r.Add(args...)
	if ctx == nil {
		ctx = context.Background()
	}
	_ = logger.Handler().Handle(ctx, r)
}

func InfoContext(ctx context.Context, msg string, args ...any) {
	log(ctx, slog.LevelInfo, msg, args...)
}

func WarnContext(ctx context.Context, msg string, args ...any) {
	log(ctx, slog.LevelWarn, msg, args...)
}

func ErrorContext(ctx context.Context, msg string, err error, args ...any) {
	errmsg := "<nil>"
	if err != nil {
		errmsg = err.Error()
	}
	args = append(args, "error", errmsg)
	log(ctx, slog.LevelError, msg, args...)
}
