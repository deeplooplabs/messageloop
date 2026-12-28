//go:build !unix

package main

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// TestPreflightFileDescriptors_NonUnixSkips pins the non-Unix stub contract:
// it neither inspects nor mutates process limits and never refuses startup,
// regardless of max_connections.
func TestPreflightFileDescriptors_NonUnixSkips(t *testing.T) {
	require.NoError(t, preflightFileDescriptors(0))
	require.NoError(t, preflightFileDescriptors(100000))
}
