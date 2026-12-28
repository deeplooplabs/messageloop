//go:build !unix

package main

import (
	"context"
	"fmt"

	"github.com/deeplooplabs/messageloop/internal/log"
)

// preflightFileDescriptors is the non-Unix counterpart of fd_preflight_unix.go:
// RLIMIT_NOFILE does not exist there (e.g. Windows developer machines), so the
// check is skipped rather than failing or refusing startup. The GOMEMLIMIT
// sizing advice is still logged once.
func preflightFileDescriptors(maxConnections int) error {
	log.InfoContext(context.Background(), fmt.Sprintf(
		"fd preflight: RLIMIT_NOFILE check skipped on non-Unix platform (server.limits.max_connections=%d); set GOMEMLIMIT (e.g. GOMEMLIMIT=6GiB) to bound the Go GC when serving large connection counts",
		maxConnections))
	return nil
}
