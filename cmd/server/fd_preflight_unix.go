//go:build unix

package main

import (
	"context"
	"fmt"
	"syscall"

	"github.com/deeplooplabs/messageloop/internal/log"
)

// fdReserveHeadroom is the connection budget kept spare on top of
// server.limits.max_connections: listeners, Redis/proxy/registry client
// sockets and internal fds must never consume the budget a full connection
// load needs (S1M-04, design §3.5 启动预检).
const fdReserveHeadroom = 1024

// getRLIMITNoFile and setRLIMITNoFile wrap syscall.Get/Setrlimit for
// RLIMIT_NOFILE. They are vars so the fd-preflight tests can inject fake
// limit tables without needing root or a real rlimit bump.
var (
	getRLIMITNoFile = func() (syscall.Rlimit, error) {
		var rl syscall.Rlimit
		if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &rl); err != nil {
			return syscall.Rlimit{}, err
		}
		return rl, nil
	}
	setRLIMITNoFile = func(rl syscall.Rlimit) error {
		return syscall.Setrlimit(syscall.RLIMIT_NOFILE, &rl)
	}
)

// fdPreflight resolves the effective RLIMIT_NOFILE for a node configured to
// serve maxConnections authenticated connections (S1M-04). When the soft
// limit is below maxConnections+fdReserveHeadroom it first raises the soft
// limit to the hard limit (never beyond); if even the hard limit cannot cover
// the budget, startup is refused with an actionable error. maxConnections <= 0
// (unlimited) never raises anything: the caller still logs the effective
// limits. Injected get/set keep the branches testable.
func fdPreflight(maxConnections int, get func() (syscall.Rlimit, error), set func(syscall.Rlimit) error) (before, after syscall.Rlimit, raised bool, err error) {
	rl, err := get()
	if err != nil {
		return syscall.Rlimit{}, syscall.Rlimit{}, false, fmt.Errorf("read RLIMIT_NOFILE: %w", err)
	}
	before, after = rl, rl
	if maxConnections <= 0 {
		return before, after, false, nil
	}
	// int64 domain: RLIMIT_NOFILE values fit comfortably and the field types
	// differ per platform (uint64 on Linux, int64 on darwin).
	needed := int64(maxConnections) + int64(fdReserveHeadroom)
	cur, hard := int64(rl.Cur), int64(rl.Max)
	if cur >= needed {
		return before, after, false, nil
	}
	if hard < needed {
		return before, after, false, fmt.Errorf(
			"server.limits.max_connections (%d) requires an RLIMIT_NOFILE soft limit of at least %d, but the hard limit is %d — raise the hard limit first (e.g. systemd LimitNOFILE, Docker ulimits, or ulimit -Hn) or lower max_connections",
			maxConnections, needed, hard)
	}
	raisedLimit := rl
	raisedLimit.Cur = rl.Max
	if err := set(raisedLimit); err != nil {
		return before, after, false, fmt.Errorf("raise RLIMIT_NOFILE soft limit to the hard limit (%d): %w", hard, err)
	}
	return before, raisedLimit, true, nil
}

// fdPreflightLogMessage renders the one always-on startup log line: the
// effective fd limits, whether the soft limit was raised, and the GOMEMLIMIT
// sizing advice. Extracted as a pure function so the print branch is testable.
func fdPreflightLogMessage(maxConnections int, before, after syscall.Rlimit, raised bool) string {
	if raised {
		return fmt.Sprintf(
			"fd preflight: raised RLIMIT_NOFILE soft limit %d → %d (hard %d) for server.limits.max_connections=%d; set GOMEMLIMIT (e.g. GOMEMLIMIT=6GiB) to bound the Go GC when serving large connection counts",
			int64(before.Cur), int64(after.Cur), int64(after.Max), maxConnections)
	}
	return fmt.Sprintf(
		"fd preflight: RLIMIT_NOFILE soft %d hard %d (server.limits.max_connections=%d); set GOMEMLIMIT (e.g. GOMEMLIMIT=6GiB) to bound the Go GC when serving large connection counts",
		int64(after.Cur), int64(after.Max), maxConnections)
}

// preflightFileDescriptors runs the fd preflight and always logs the one
// effective-limits line with the GOMEMLIMIT advice. It returns an error (and
// the caller refuses startup) when the configured max_connections cannot be
// covered even by the hard limit. Unix only; see fd_preflight_other.go.
func preflightFileDescriptors(maxConnections int) error {
	before, after, raised, err := fdPreflight(maxConnections, getRLIMITNoFile, setRLIMITNoFile)
	if err != nil {
		return err
	}
	log.InfoContext(context.Background(), fdPreflightLogMessage(maxConnections, before, after, raised))
	return nil
}
