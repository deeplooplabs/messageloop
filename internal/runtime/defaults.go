package runtime

import "time"

// Centralized default constants used by the Node runtime.
const (
	// DefaultMaxMessageSize is the maximum inbound message size in bytes (64 KB).
	DefaultMaxMessageSize = 64 * 1024

	// DefaultHeartbeatIdleTimeout is the idle timeout before a client is disconnected.
	DefaultHeartbeatIdleTimeout = 300 * time.Second

	// MaxRecoveredPublications caps the total number of publications delivered
	// during history recovery for a single Connect or Subscribe request
	// (shared across all channels in that request). Exceeding publications are
	// truncated and surfaced in RecoverResult.truncated.
	MaxRecoveredPublications = 1000

	// DefaultShutdownTimeout is the maximum time to wait for graceful shutdown.
	DefaultShutdownTimeout = 10 * time.Second

	// DefaultMaxConcurrentResumes is the node-level resume concurrency
	// ceiling applied when cluster.max_concurrent_resumes is not configured
	// (S1M-14, design §3.3 resume). The ceiling spans the whole resume —
	// lease read through subscription recovery.
	DefaultMaxConcurrentResumes = 2000

	// DefaultResumeReplayRate is the node-level shared replay budget in
	// publications per second applied when cluster.resume_replay_rate is
	// not configured (S1M-14, design §3.3 resume).
	DefaultResumeReplayRate = 50000
)
