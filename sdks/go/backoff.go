package messageloopgo

import (
	"math"
	"time"
)

// jitteredDelay computes the full-jitter reconnect delay for attempt n
// (0-based):
//
//	delay = random(0, min(max, initial × factor^n))
//
// r is the injected uniform sample in [0,1) (production callers pass
// math/rand/v2's rand.Float64()) so the computation stays a pure, testable
// function. Every attempt samples independently: the upper bound still grows
// exponentially with n up to max, but simultaneous disconnects no longer
// reconnect in lockstep. Degenerate inputs are defended: negative attempts
// count as 0, a non-positive (or NaN) bound collapses to 0, and r outside
// [0,1) is clamped into it.
func jitteredDelay(initial time.Duration, factor float64, attempts int, max time.Duration, r float64) time.Duration {
	if attempts < 0 {
		attempts = 0
	}
	bound := float64(initial) * math.Pow(factor, float64(attempts))
	if bound > float64(max) {
		bound = float64(max)
	}
	if !(bound > 0) { // covers non-positive and NaN bounds
		return 0
	}
	if !(r >= 0) { // covers negative and NaN samples
		r = 0
	} else if r >= 1 {
		r = math.Nextafter(1, 0)
	}
	return time.Duration(bound * r)
}
