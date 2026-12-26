package messageloopgo

import (
	"math"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// sampleJustBelowOne is the largest float64 below 1: with this sample the
// delay must sit at (just under) the upper bound of the attempt.
var sampleJustBelowOne = math.Nextafter(1, 0)

func TestJitteredDelay_ZeroSampleIsZeroDelay(t *testing.T) {
	assert := assert.New(t)
	assert.Equal(time.Duration(0), jitteredDelay(time.Second, 2.0, 0, 30*time.Second, 0))
}

func TestJitteredDelay_SampleNearOneApproachesBound(t *testing.T) {
	assert := assert.New(t)
	got := jitteredDelay(time.Second, 2.0, 0, 30*time.Second, sampleJustBelowOne)
	assert.Greater(got, time.Duration(0))
	assert.LessOrEqual(got, time.Second)
	assert.Less(time.Second-got, time.Microsecond)
}

func TestJitteredDelay_BoundConvergesToMax(t *testing.T) {
	assert := assert.New(t)
	for _, tc := range []struct {
		attempts int
		bound    time.Duration
	}{
		{0, 1 * time.Second},
		{1, 2 * time.Second},
		{2, 4 * time.Second},
		{3, 8 * time.Second},
		{4, 16 * time.Second},
		{5, 30 * time.Second}, // capped from here on
		{30, 30 * time.Second},
	} {
		got := jitteredDelay(time.Second, 2.0, tc.attempts, 30*time.Second, sampleJustBelowOne)
		assert.Greater(got, time.Duration(0), "attempts=%d", tc.attempts)
		assert.LessOrEqual(got, tc.bound, "attempts=%d", tc.attempts)
		assert.Less(tc.bound-got, time.Microsecond, "attempts=%d", tc.attempts)
	}
}

func TestJitteredDelay_DefendsDegenerateInputs(t *testing.T) {
	assert := assert.New(t)
	// Zero or negative initial delay collapses to zero regardless of sample.
	assert.Equal(time.Duration(0), jitteredDelay(0, 2.0, 3, 30*time.Second, 0.7))
	assert.Equal(time.Duration(0), jitteredDelay(-time.Second, 2.0, 3, 30*time.Second, 0.7))
	// A zero max caps every bound to zero.
	assert.Equal(time.Duration(0), jitteredDelay(time.Second, 2.0, 3, 0, 0.7))
	// Negative attempts count as zero.
	assert.Equal(
		jitteredDelay(time.Second, 2.0, 0, 30*time.Second, 0.5),
		jitteredDelay(time.Second, 2.0, -7, 30*time.Second, 0.5),
	)
	// Out-of-range samples clamp into [0,1).
	assert.Equal(time.Duration(0), jitteredDelay(time.Second, 2.0, 0, 30*time.Second, -0.5))
	assert.Equal(time.Duration(0), jitteredDelay(time.Second, 2.0, 0, 30*time.Second, math.NaN()))
	nearOne := jitteredDelay(time.Second, 2.0, 0, 30*time.Second, 2.0)
	assert.Less(nearOne, time.Second)
	assert.Greater(nearOne, time.Second-time.Microsecond)
}

func TestJitteredDelay_MeanTracksHalfTheBound(t *testing.T) {
	assert := assert.New(t)
	// Fixed seed: the distribution must hold deterministically, not flaky.
	rng := rand.New(rand.NewPCG(42, 2026))
	const samples = 2000
	const bound = 8 * time.Second // min(30s, 1s × 2³)
	var total time.Duration
	for i := 0; i < samples; i++ {
		total += jitteredDelay(time.Second, 2.0, 3, 30*time.Second, rng.Float64())
	}
	mean := total / samples
	assert.GreaterOrEqual(mean, time.Duration(0.4*float64(bound)))
	assert.LessOrEqual(mean, time.Duration(0.6*float64(bound)))
}
