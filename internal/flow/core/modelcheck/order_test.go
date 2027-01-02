package modelcheck_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// orderFlow is the scenario of property 5: both toy units implement with
// their engineers' runs in progress, so the two submissions may arrive and
// be processed in either order. With firstWins, a submission registers only
// while no unit has one, a rule whose outcome depends on the order. With
// firstMarksTask, the first submission also sends the task back to
// decomposing unless it is the first toy unit's, so only the task's state
// depends on the order. The scenario ends once both runs' results are
// processed. Only a unit left implementing under firstWins is decided while
// implementing, so the rows listed leave out the engineer's row.
type orderFlow struct {
	firstWins      bool
	firstMarksTask bool
	excuse         func(first, then *modelcheck.World) bool
}

var decomposeRow = toyRow("任务的判定表", "toy-decompose")

func (c orderFlow) scenario(t *testing.T) modelcheck.Scenario {
	t.Helper()
	r := &core.Rules{}
	for _, err := range []error{
		r.Units.Add(toyRun, flow.UnitImplementing, core.WhereOwn, runRow, c.runRule),
		r.UnitNext.Add(flow.UnitImplementing, 1, engineerRow, wait("engineer", engineerRow)),
		r.UnitNext.Add(flow.UnitInReview, 1, reviewRow, wait("review", reviewRow)),
		r.TaskNext.Add(flow.TaskAwaitingUnits, 1, unitsRow, wait("units", unitsRow)),
		r.TaskNext.Add(flow.TaskDecomposing, 1, decomposeRow, wait("architect", decomposeRow)),
	} {
		if err != nil {
			t.Fatalf("registering the order flow: %v", err)
		}
	}
	// The ceilings are at most 1.2 times the 18 and 16 worlds measured.
	ceiling := 21
	if c.firstWins {
		ceiling = 19
	}
	return modelcheck.Scenario{
		Name:    fmt.Sprintf("two units submitting, first wins %v, first marks the task %v", c.firstWins, c.firstMarksTask),
		World:   orderWorld(t),
		Rules:   r,
		Stages:  modelcheck.Stages{Routes: toyRoutes, Decided: core.DecidedSet},
		Sources: []modelcheck.Source{{Name: "sessions", Events: sessionEvents}},
		Ceiling: ceiling,
		Goal: func(w *modelcheck.World) bool {
			return len(w.Runs)+len(w.Pending)+len(w.Changes) == 0
		},
		Rows:  []string{runRow, reviewRow, unitsRow},
		Order: &modelcheck.Order{Excuse: c.excuse},
	}
}

// orderWorld returns the world the order flow starts from: the task waits
// for its units, which implement with their engineers' runs in progress.
func orderWorld(t *testing.T) *modelcheck.World {
	t.Helper()
	opts := []coretest.Option{nil}
	var infos []port.ItemInfo
	for _, tu := range toyUnits {
		opts = append(opts, coretest.WithUnit(tu.id, flow.UnitImplementing, coretest.OfTask(task), func(u *core.UnitView) {
			u.Flow.Run = flow.RunRunning
		}))
		infos = append(infos, port.ItemInfo{ID: tu.id, Kind: port.ItemKindUnit, Project: project, Task: task, Status: port.StatusStarted})
	}
	opts[0] = coretest.WithTask(task, flow.TaskAwaitingUnits, func(v *core.TaskView) { v.Ledger.Units = infos })
	w, err := modelcheck.NewWorld(coretest.NewSnapshot(project, t0, opts...), &fixtureLedger{})
	if err != nil {
		t.Fatalf("new world: %v", err)
	}
	w.Sessions, w.Runs = map[ids.SessionID]modelcheck.Session{}, map[modelcheck.Session]ids.RunID{}
	for _, tu := range toyUnits {
		s := modelcheck.Session{Role: modelcheck.RoleEngineer, Object: unitRefOf(tu.id)}
		w.Sessions[tu.engineer], w.Runs[s] = s, tu.engineerRun
	}
	return w
}

// runRule registers an engineer's submission; under firstWins only while no
// unit has one.
func (c orderFlow) runRule(s *core.Snapshot, in core.Input, o core.ObjectRef) core.Plan {
	first := submitted(s) == 0
	if c.firstWins && !first {
		return discard(runRow)
	}
	p := toyFlow{}.runRule(s, in, o)
	if c.firstMarksTask && first {
		p.Flow = append(p.Flow, core.TaskRecordWrite{Task: task, ArchitectReturned: o.ID == string(toyUnits[0].id)})
	}
	return p
}

// submitted counts the units with a valid submission.
func submitted(s *core.Snapshot) int {
	n := 0
	for _, u := range s.Units {
		if u.Ledger.ValidSubmission != "" {
			n++
		}
	}
	return n
}

// oneSubmitted is the exception written for the first-wins rule: two worlds
// in each of which exactly one unit has a submission may differ in which.
func oneSubmitted(first, then *modelcheck.World) bool {
	return submitted(first.Snapshot) == 1 && submitted(then.Snapshot) == 1
}

// TestOrderIndependence checks property 5 on the order flow: registering
// every submission, the outcome does not depend on the order they arrive
// in; under the first-wins rule the two orders are reported with the
// shortest trace of each world, the unit in review in each named, and
// under the rule that marks the task, the task's state in each named; the
// declared exception excuses the first-wins pair.
func TestOrderIndependence(t *testing.T) {
	pinned(t, modelcheck.Run(t, orderFlow{}.scenario(t)), counts{18, 24, 6})

	u1, u2 := string(toyUnits[0].id), string(toyUnits[1].id)
	pinned(t, orderFailure(t, orderFlow{firstWins: true},
		"property 5: after the facts [u1 submits, u2 submits]",
		"first unit "+u1+": in-review", "then unit "+u1+": implementing",
		"first unit "+u2+": implementing", "then unit "+u2+": in-review",
		"shortest trace, 5 steps:", "the world it differs from\nshortest trace, 5 steps:",
	), counts{16, 21, 5})
	pinned(t, orderFailure(t, orderFlow{firstMarksTask: true},
		"property 5: after the facts [u1 submits, u2 submits]",
		"first task "+string(task)+": awaiting-units", "then task "+string(task)+": decomposing",
	), counts{18, 24, 6})

	pinned(t, modelcheck.Run(t, orderFlow{firstWins: true, excuse: oneSubmitted}.scenario(t)), counts{16, 22, 5})
}

// orderFailure runs c's scenario, requires one failure containing each of
// want and returns the statistics of the exploration.
func orderFailure(t *testing.T, c orderFlow, want ...string) modelcheck.Stats {
	t.Helper()
	f := &failures{TB: t}
	st := modelcheck.Run(f, c.scenario(t))
	if len(f.errs) != 1 || slices.ContainsFunc(want, func(w string) bool { return !strings.Contains(f.errs[0], w) }) {
		t.Fatalf("reported %q, want one failure with each of %q", f.errs, want)
	}
	t.Log(f.errs[0])
	return st
}
