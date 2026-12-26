//go:build !race

package runtime_test

import "time"

// takeoverRaceCtxBudget bounds one race iteration's whole connect chain:
// auth → lease/snapshot reads → CAS → the takeover Evict round-trip (fence +
// full closeTerminal teardown) → hub import → restore. The family asserts
// fencing and atomicity (no transient commits after a fence), not wall-clock
// latency — this budget only bounds a stuck iteration. 10s holds comfortably
// without the race detector; under `-race` on loaded CI runners the same
// chain occasionally exceeds it (the family flaked at cc4621f — pre-S1M-11 —
// with the same :317 deadline signature), so the race build widens the budget
// threefold instead.
const takeoverRaceCtxBudget = 10 * time.Second

// takeoverRaceTimeout is the family's barrier-wait budget without the race
// detector (3s holds comfortably; see takeover_race_budget_test.go for the
// race build's rationale).
const takeoverRaceTimeout = 3 * time.Second
