package core

import (
	"slices"
	"testing"
	"time"
)

// quickParams are the train params of the gate's scenarios.
func quickParams() TrainParams {
	return TrainParams{
		BasicCheckCommand: "make check", MaxSegments: 2, PollInterval: time.Minute, MaxCheckRetries: 2,
		MaxStepFailures: 3, StepTimeout: 10 * time.Minute, FailureDeadline: 24 * time.Hour,
	}
}

type namedScenario struct {
	name string
	scenario
}

// quickScenarios are the gate's scenarios. Each ceiling is at most 1.2 times the states the scenario reached when
// its bounds were chosen.
func quickScenarios() []namedScenario {
	regular := func(u UnitRef) scenarioUnit { return scenarioUnit{unit: u, priority: PriorityRegular} }
	return []namedScenario{
		{"basic", scenario{units: []scenarioUnit{regular("a"), regular("b")}, params: quickParams(), ceiling: 270}},
	}
}

// landedMark marks a configuration in which every unit of the scenario has landed.
func (sc *scenario) landedMark(w world) uint64 {
	for _, u := range sc.units {
		if e := w.State.latestEntry(u.unit); e == nil || e.Status != EntryLanded {
			return 0
		}
	}
	return 1
}

// TestExploreQuick explores each scenario of the gate's tier exhaustively within its ceiling, after checking that
// the canonical key covers every field of a configuration.
func TestExploreQuick(t *testing.T) {
	checkKeyCovers(t)
	for _, q := range quickScenarios() {
		t.Run(q.name, func(t *testing.T) {
			t.Parallel()
			sys := q.system()
			sys.marks = q.landedMark
			g, err := explore(sys)
			t.Logf("%s: %v", q.name, g.stats)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Contains(g.marks, 1) {
				t.Fatal("no configuration has every unit landed")
			}
		})
	}
}
