package core

import (
	"slices"
	"sync"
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

func regularUnit(u UnitRef, deps ...Dependency) scenarioUnit {
	return scenarioUnit{unit: u, priority: PriorityRegular, deps: deps}
}

func priorityUnit(u UnitRef, deps ...Dependency) scenarioUnit {
	return scenarioUnit{unit: u, priority: PriorityHigh, deps: deps}
}

// quickScenarios are the gate's scenarios; together they produce every variant of coverageNames. Each ceiling is
// at most 1.2 times the states the scenario reached when its bounds were chosen.
func quickScenarios() []namedScenario {
	two := []scenarioUnit{regularUnit("a"), regularUnit("b")}
	return []namedScenario{
		{"basic", scenario{units: two, ceiling: 272}},
		{"dependency", scenario{
			units:  []scenarioUnit{regularUnit("a"), regularUnit("b", Dependency{Unit: "a", Step: DependencyBoarded})},
			budget: budget{budgetUnknownLanding: 1}, ceiling: 391,
		}},
		{"alight-resubmit", scenario{units: two, budget: budget{budgetAlight: 1, budgetResubmit: 1}, ceiling: 4446}},
		{"failure-fix", scenario{units: two, budget: budget{budgetCheckFailure: 1}, ceiling: 7256}},
		{"hold", scenario{units: two, budget: budget{budgetHold: 1, budgetConflict: 1}, ceiling: 7950}},
		{"hold-yield", scenario{
			units: []scenarioUnit{regularUnit("a"), priorityUnit("b")}, budget: budget{budgetHold: 1},
			ceiling: 2673,
		}},
	}
}

// landedMark is 1 when every unit of the scenario has landed, 0 otherwise.
func (sc *scenario) landedMark(w world) uint64 {
	for _, u := range sc.units {
		if e := w.State.latestEntry(u.unit); e == nil || e.Status != EntryLanded {
			return 0
		}
	}
	return 1
}

// The variants of input, result and event the coverage check of TestExploreQuick looks for.
const (
	coverSubmit = iota
	coverHold
	coverRelease
	coverAlight
	coverFixAnswer
	coverRebuildAnswer
	coverFetchDone
	coverReplayDone
	coverBasicCheckDone
	coverPushDone
	coverCheckStartDone
	coverCheckConcluded
	coverFastForwardSucceeded
	coverFastForwardUnknown
	coverTipReadDone
	coverReplayConflict
	coverCheckFailed
	coverBoarded
	coverLanded
	coverReportConflict
	coverReportInChange
	coverReportUnclear
	coverVoidCascaded
	coverVoidAnswer
	coverVoidDeadline
	coverVoidAlight
	coverVoidYielded
	coverYieldHold
	coverYieldAlight
	coverVariants
)

var coverageNames = [coverVariants]string{
	coverSubmit: "Submit", coverHold: "Hold", coverRelease: "Release", coverAlight: "Alight",
	coverFixAnswer: "FixAnswer", coverRebuildAnswer: "RebuildAnswer", coverFetchDone: "FetchDone",
	coverReplayDone: "ReplayDone", coverBasicCheckDone: "BasicCheckDone", coverPushDone: "PushDone",
	coverCheckStartDone: "CheckStartDone", coverCheckConcluded: "CheckConcluded",
	coverFastForwardSucceeded: "FastForwardDone succeeded", coverFastForwardUnknown: "FastForwardDone unknown",
	coverTipReadDone: "TipReadDone", coverReplayConflict: "ReplayConflict", coverCheckFailed: "CheckFailed",
	coverBoarded: "Boarded", coverLanded: "Landed", coverReportConflict: "report replay_conflict",
	coverReportInChange: "report check_failed_in_change", coverReportUnclear: "report check_failed_unclear",
	coverVoidCascaded: "Voided cascaded", coverVoidAnswer: "Voided answer", coverVoidDeadline: "Voided deadline",
	coverVoidAlight: "Voided alight", coverVoidYielded: "Voided yielded_to_priority", coverYieldHold: "Yielded hold",
	coverYieldAlight: "Yielded alight",
}

var voidCoverage = map[VoidReason]int{
	VoidCascaded: coverVoidCascaded, VoidAnswer: coverVoidAnswer, VoidDeadline: coverVoidDeadline,
	VoidAlight: coverVoidAlight, VoidYieldedToPriority: coverVoidYielded,
}

var reportCoverage = map[ReportReason]int{
	ReasonReplayConflict: coverReportConflict, ReasonCheckFailedInChange: coverReportInChange,
	ReasonCheckFailedUnclear: coverReportUnclear,
}

// coverage returns the variants transition s produces, one bit each.
func coverage(s step) uint64 {
	var m uint64
	in := -1
	switch x := s.input.(type) {
	case Submit:
		in = coverSubmit
	case Hold:
		in = coverHold
	case Release:
		in = coverRelease
	case Alight:
		in = coverAlight
	case FixAnswer:
		in = coverFixAnswer
	case RebuildAnswer:
		in = coverRebuildAnswer
	case FetchDone:
		in = coverFetchDone
	case ReplayDone:
		in = coverReplayDone
	case BasicCheckDone:
		in = coverBasicCheckDone
	case PushDone:
		in = coverPushDone
	case CheckStartDone:
		in = coverCheckStartDone
	case CheckConcluded:
		in = coverCheckConcluded
	case FastForwardDone:
		in = coverFastForwardSucceeded
		if x.Outcome == FastForwardUnknown {
			in = coverFastForwardUnknown
		}
	case TipReadDone:
		in = coverTipReadDone
	case ReplayConflict:
		in = coverReplayConflict
	case CheckFailed:
		in = coverCheckFailed
	}
	if in >= 0 {
		m |= 1 << in
	}
	for _, ev := range s.events {
		switch ev := ev.(type) {
		case Boarded:
			m |= 1 << coverBoarded
		case Landed:
			m |= 1 << coverLanded
		case AuthorNeeded:
			m |= coverBit(reportCoverage, ev.Reason)
		case JudgementNeeded:
			m |= coverBit(reportCoverage, ev.Reason)
		case Voided:
			m |= coverBit(voidCoverage, ev.Reason)
		case Yielded:
			if ev.Cause == YieldHold {
				m |= 1 << coverYieldHold
			} else {
				m |= 1 << coverYieldAlight
			}
		}
	}
	return m
}

func coverBit[K comparable](variants map[K]int, k K) uint64 {
	if i, ok := variants[k]; ok {
		return 1 << i
	}
	return 0
}

// runScenario explores q with every checker and logs its statistics; observe is passed to check.
func runScenario(t *testing.T, q namedScenario, observe func(step)) *exploration[world, step] {
	t.Helper()
	if q.params.MaxSegments == 0 {
		q.params = quickParams()
	}
	g, err := q.check(observe)
	t.Logf("%s: %v", q.name, g.stats)
	if err != nil {
		t.Fatal(err)
	}
	return g
}

// TestExploreIsReproducible checks that two searches of the same scenario reach the same configurations in the
// same order.
func TestExploreIsReproducible(t *testing.T) {
	scenarios := quickScenarios()
	q := scenarios[slices.IndexFunc(scenarios, func(q namedScenario) bool { return q.name == "basic" })]
	first, second := runScenario(t, q, nil).stats, runScenario(t, q, nil).stats
	if first.states != second.states || first.edges != second.edges || first.digest != second.digest {
		t.Fatalf("first search %v, second %v", first, second)
	}
}

// TestExploreQuick explores each scenario of the gate's tier exhaustively within its ceiling with every property
// checker, after checking that the canonical key covers every field of a configuration; when every scenario ran,
// it also checks that together they produce every input, result and event variant the core handles.
func TestExploreQuick(t *testing.T) {
	checkKeyCovers(t)
	scenarios := quickScenarios()
	var mu sync.Mutex
	var covered uint64
	var done int
	t.Cleanup(func() {
		if done < len(scenarios) {
			return
		}
		for i, name := range coverageNames {
			if covered&(1<<i) == 0 {
				t.Errorf("no scenario produces %s", name)
			}
		}
	})
	for _, q := range scenarios {
		t.Run(q.name, func(t *testing.T) {
			t.Parallel()
			var seen uint64
			g := runScenario(t, q, func(s step) { seen |= coverage(s) })
			if !slices.ContainsFunc(g.marks, func(m uint64) bool { return m&(1<<markAllLanded) != 0 }) {
				t.Fatal("no configuration has every unit landed")
			}
			mu.Lock()
			defer mu.Unlock()
			covered |= seen
			done++
		})
	}
}
