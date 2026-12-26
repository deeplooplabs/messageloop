//go:build race

package runtime_test

import "time"

// takeoverRaceCtxBudget is the per-iteration context budget of the takeover
// race family under the race detector (see takeover_race_budget_norace_test.go
// for the non-race value and the rationale).
const takeoverRaceCtxBudget = 30 * time.Second
