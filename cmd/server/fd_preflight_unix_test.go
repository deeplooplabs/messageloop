//go:build unix

package main

// S1M-04 tests: the startup fd preflight. The three branches (soft already
// sufficient, soft raised to hard, hard insufficient → refuse startup) plus
// the error branches are exercised through injected rlimit tables; the
// always-on log line is asserted through its extracted pure renderer.

import (
	"errors"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func fakeLimits(soft, hard uint64) func() (syscall.Rlimit, error) {
	return func() (syscall.Rlimit, error) {
		return syscall.Rlimit{Cur: soft, Max: hard}, nil
	}
}

func recordingSetter(calls *[]syscall.Rlimit) func(syscall.Rlimit) error {
	return func(rl syscall.Rlimit) error {
		*calls = append(*calls, rl)
		return nil
	}
}

// TestFDPreflight_UnlimitedLeavesLimitsAlone: without max_connections the
// preflight never touches the rlimit (it only logs the effective values).
func TestFDPreflight_UnlimitedLeavesLimitsAlone(t *testing.T) {
	var calls []syscall.Rlimit
	before, after, raised, err := fdPreflight(0, fakeLimits(1024, 4096), recordingSetter(&calls))
	require.NoError(t, err)
	assert.False(t, raised)
	assert.Equal(t, uint64(1024), before.Cur)
	assert.Equal(t, uint64(1024), after.Cur)
	assert.Empty(t, calls, "no raise must be attempted")
}

// TestFDPreflight_SufficientSoftSkipsRaise: a soft limit already covering
// max_connections + headroom must not be touched.
func TestFDPreflight_SufficientSoftSkipsRaise(t *testing.T) {
	var calls []syscall.Rlimit
	_, after, raised, err := fdPreflight(10000, fakeLimits(20000, 65535), recordingSetter(&calls))
	require.NoError(t, err)
	assert.False(t, raised)
	assert.Equal(t, uint64(20000), after.Cur)
	assert.Empty(t, calls)
}

// TestFDPreflight_RaisesSoftToHard: a soft limit below the budget is raised
// to the hard limit (never beyond), and the result reports the raise.
func TestFDPreflight_RaisesSoftToHard(t *testing.T) {
	var calls []syscall.Rlimit
	before, after, raised, err := fdPreflight(10000, fakeLimits(1024, 65535), recordingSetter(&calls))
	require.NoError(t, err)
	assert.True(t, raised)
	assert.Equal(t, uint64(1024), before.Cur, "before must report the original soft limit")
	assert.Equal(t, uint64(65535), after.Cur, "the soft limit must be raised to the hard limit")
	assert.Equal(t, uint64(65535), after.Max, "the hard limit must stay untouched")
	require.Len(t, calls, 1)
	assert.Equal(t, uint64(65535), calls[0].Cur)
	assert.Equal(t, uint64(65535), calls[0].Max)
}

// TestFDPreflight_HardLimitTooLowRefusesStartup: when even the hard limit
// cannot cover max_connections + headroom, startup is refused with an
// actionable error and no raise is attempted.
func TestFDPreflight_HardLimitTooLowRefusesStartup(t *testing.T) {
	var calls []syscall.Rlimit
	_, _, _, err := fdPreflight(100000, fakeLimits(1024, 65535), recordingSetter(&calls))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "server.limits.max_connections (100000)")
	assert.Contains(t, err.Error(), "hard limit")
	assert.Empty(t, calls, "no raise must be attempted")
}

// TestFDPreflight_SoftRaiseFailureRefusesStartup: a failing Setrlimit must
// refuse startup instead of running under the shortfall.
func TestFDPreflight_SoftRaiseFailureRefusesStartup(t *testing.T) {
	setErr := errors.New("operation not permitted")
	_, _, raised, err := fdPreflight(10000, fakeLimits(1024, 65535), func(syscall.Rlimit) error {
		return setErr
	})
	require.Error(t, err)
	assert.False(t, raised)
	assert.ErrorIs(t, err, setErr)
	assert.Contains(t, err.Error(), "raise RLIMIT_NOFILE")
}

// TestFDPreflight_GetrlimitFailureRefusesStartup: an unreadable rlimit must
// refuse startup (fail closed) rather than silently skipping the check.
func TestFDPreflight_GetrlimitFailureRefusesStartup(t *testing.T) {
	getErr := errors.New("getrlimit failed")
	_, _, _, err := fdPreflight(10000, func() (syscall.Rlimit, error) {
		return syscall.Rlimit{}, getErr
	}, func(syscall.Rlimit) error { return nil })
	require.Error(t, err)
	assert.ErrorIs(t, err, getErr)
	assert.Contains(t, err.Error(), "read RLIMIT_NOFILE")
}

// TestFDPreflightLogMessage: the always-on startup line carries the effective
// limits and the GOMEMLIMIT advice, and mentions the raise when one happened.
func TestFDPreflightLogMessage(t *testing.T) {
	msg := fdPreflightLogMessage(0, syscall.Rlimit{Cur: 1024, Max: 4096}, syscall.Rlimit{Cur: 1024, Max: 4096}, false)
	assert.Contains(t, msg, "1024")
	assert.Contains(t, msg, "4096")
	assert.Contains(t, msg, "max_connections=0")
	assert.Contains(t, msg, "GOMEMLIMIT")
	assert.False(t, strings.Contains(msg, "→"), "an unraised preflight must not claim a raise")

	raisedMsg := fdPreflightLogMessage(10000, syscall.Rlimit{Cur: 1024, Max: 65535}, syscall.Rlimit{Cur: 65535, Max: 65535}, true)
	assert.Contains(t, raisedMsg, "1024 → 65535")
	assert.Contains(t, raisedMsg, "GOMEMLIMIT")
}

// TestPreflightFileDescriptors_RunsWithRealLimit executes the live wiring
// path against the process's actual rlimit with max_connections=0: it must
// log and return without raising anything.
func TestPreflightFileDescriptors_RunsWithRealLimit(t *testing.T) {
	require.NoError(t, preflightFileDescriptors(0))
}
