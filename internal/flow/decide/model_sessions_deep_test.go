//go:build deepcheck

package decide_test

import (
	"testing"

	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
	"github.com/wangzw/deepflow/internal/flow/decide/decidetest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// TestModelSessionsDeep runs the gate's scenarios with wider budgets: every
// way a run ends that the rows of this package take, once each, for the
// engineer and the review, the limit being two; the starts without a sandbox
// place or with their result unknown, where a resend that ends without a
// place is sent again and gets back the run the first execution began; and
// the gate's pauseDuringStart with a restart at any point. They reach
// 6,577, 22,918, 5,187 and 746 worlds; each ceiling is 1.2 times that.
func TestModelSessionsDeep(t *testing.T) {
	runs := map[string]int{
		decidetest.ClassRunStopped: 1, decidetest.ClassRunNoResult: 1, decidetest.ClassRunInvalidResult: 1,
		decidetest.ClassRunLost: 1, decidetest.ClassRunLostUnconfirmed: 1, decidetest.ClassRunServerError: 1,
	}
	for _, sc := range []scenario{
		{
			name: "engineer runs, every end", state: flow.UnitImplementing, role: port.SessionKindEngineer, limit: 2,
			budgets: runs, ceiling: 7_892,
			rows: []string{rowStopped, rowInvalid, rowStart, fixtureRow("engineer"), fixtureRow("blocked")},
		},
		{
			name: "review runs, every end", state: flow.UnitInReview, role: port.SessionKindReviewer, limit: 2,
			budgets: runs, ceiling: 27_501,
			rows: []string{rowStopped, rowInvalid, rowStart, fixtureRow("review"), fixtureRow("concluded")},
		},
		{
			name: "engineer starts without a place or unknown", state: flow.UnitImplementing, role: port.SessionKindEngineer, limit: 2,
			budgets: map[string]int{
				decidetest.ClassNoSandboxPlace: 1, decidetest.ClassStartUnknown: 1,
				decidetest.ClassRunNoResult: 1, decidetest.ClassRunStopped: 1,
			},
			ceiling: 6_224,
			rows:    []string{rowStopped, rowInvalid, rowStart, fixtureRow("engineer"), fixtureRow("blocked")},
		},
		{
			name: "pause during a start, restart at any point", state: flow.UnitImplementing, role: port.SessionKindEngineer, limit: 2,
			budgets: map[string]int{"pause": 1, modelcheck.ClassRestart: 1}, user: userPause(startExecuting, stillWorld), valid: unlessPausing,
			ceiling: 895,
			rows:    append([]string{rowStopped, rowStart, fixtureRow("engineer"), fixtureRow("blocked")}, pauseRows...),
		},
	} {
		t.Run(sc.name, func(t *testing.T) { sc.run(t) })
	}
}

// pauseAroundStart: the user pauses the project once, at any point, and
// resumes it at any point: a start recorded before the pause is not
// executed and the next step is worked out again after the resume; a start
// executing when the pause comes gets a stop-run for its run once its result
// is processed, and the run stops. It reaches 4,616 worlds; the ceiling is
// 1.2 times that. The gate's pauseDuringStart is its narrowed version.
var pauseAroundStart = scenario{
	name: "pause around a start", state: flow.UnitImplementing, role: port.SessionKindEngineer, limit: 2,
	budgets: map[string]int{"pause": 1}, user: userPause(nil, nil),
	ceiling: 5_539,
	rows:    append([]string{rowStopped, rowStart, fixtureRow("engineer"), fixtureRow("blocked")}, pauseRows...),
}

// TestModelSessionsDeepPauseAroundStart runs pauseAroundStart and checks that
// a start ended not executed and that a start's result was processed while
// its run should stop.
func TestModelSessionsDeepPauseAroundStart(t *testing.T) {
	if c := pauseAroundStart.run(t); c.refused == 0 || c.stops == 0 {
		t.Errorf("starts not executed %d, starts processed while the run should stop %d, want both", c.refused, c.stops)
	}
}
