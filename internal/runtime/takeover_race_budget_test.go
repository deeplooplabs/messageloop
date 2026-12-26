//go:build race

package runtime_test

import "time"

// takeoverRaceCtxBudget is the per-iteration context budget of the takeover
// race family under the race detector (see takeover_race_budget_norace_test.go
// for the non-race value and the rationale).
const takeoverRaceCtxBudget = 30 * time.Second

// takeoverRaceTimeout is the family's barrier-wait budget under the race
// detector: the detector stretches the handler path to the marshal/proxy
// gates enough on loaded runners that the non-race 3s occasionally expires
// before the handler reaches the barrier (observed on the
// Broadcast_BeforeEnqueue marshal gate).
const takeoverRaceTimeout = 10 * time.Second
