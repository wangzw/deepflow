package modelcheck_test

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// TestRecordCountsAdvancing checks that recording a new advancing action adds
// one to its object's Advanced, and that recording it again, an action that
// does not advance or an action about a requirement changes no count.
func TestRecordCountsAdvancing(t *testing.T) {
	w := newWorld(t)
	counts := func() []int {
		s := w.Snapshot
		return []int{s.Units[unit].Flow.Advanced, s.Tasks[task].Advanced, s.Reports[report].Advanced, s.ProjectView.Advanced}
	}
	about := func(kind core.ActionKind, key string, o core.ObjectRef) core.Action {
		return core.Action{Kind: kind, Project: project, Object: o, Key: ids.IdempotencyKey(key)}
	}
	start := action(core.ActionStartEngineer, "start-1")
	for _, step := range []struct {
		what string
		plan core.Plan
		want []int
	}{
		{"a new advancing action", plan(nil, start), []int{1, 0, 0, 0}},
		{"the same action again", plan(nil, start), []int{1, 0, 0, 0}},
		{"an action that does not advance", plan(nil, action(core.ActionCloseUnitIssue, "close-1")), []int{1, 0, 0, 0}},
		{"a second advancing action after the first finished", plan([]core.FlowWrite{core.ActionWrite{Action: start.Ref()}},
			action(core.ActionStartReview, "review-1")), []int{2, 0, 0, 0}},
		{"a task's, a report's and the project's", plan(nil,
			about(core.ActionStartArchitect, "architect-1", core.ObjectRef{Kind: core.ObjectTask, ID: string(task)}),
			about(core.ActionStartTriage, "triage-1", core.ObjectRef{Kind: core.ObjectReport, ID: string(report)}),
			about(core.ActionStartDispatcher, "dispatcher-1", core.ObjectRef{Kind: core.ObjectProject})), []int{2, 1, 1, 1}},
		{"a requirement's", plan(nil, about(core.ActionCheckRequirement, "check-1",
			core.ObjectRef{Kind: core.ObjectRequirement, ID: "0190a0b2-0000-7000-8000-0000000000b6"})), []int{2, 1, 1, 1}},
	} {
		if err := w.ApplyPlan(step.plan, unitRef, &modelcheck.Applied{}); err != nil {
			t.Fatalf("recording %s: %v", step.what, err)
		}
		equal(t, "counts after recording "+step.what, counts(), step.want)
	}
}

// startKey keys the engineer's start of an implementing unit.
type startKey func(s *core.Snapshot, o core.ObjectRef) ids.IdempotencyKey

func nextAdvanceKey(s *core.Snapshot, o core.ObjectRef) ids.IdempotencyKey {
	return s.NextAdvanceKey(core.ActionStartEngineer, o)
}

func kindObjectKey(_ *core.Snapshot, o core.ObjectRef) ids.IdempotencyKey {
	return ids.IdempotencyKey(string(core.ActionStartEngineer) + "/" + o.ID)
}

func held(u *core.UnitView) bool {
	return slices.ContainsFunc(u.Ledger.Holds, func(h port.Hold) bool { return h.ReleasedAt == nil })
}

// heldStart is the next step of an implementing unit: it waits while the unit
// has an open hold or its engineer runs, and starts the engineer otherwise.
func heldStart(key startKey) core.NextRule {
	return func(s *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
		u := s.Units[ids.ItemID(o.ID)]
		switch {
		case held(u):
			return core.Next{Object: o, Wait: "hold", Row: engineerRow}, true
		case u.Flow.Run == flow.RunRunning:
			return core.Next{Object: o, Wait: "engineer", Row: engineerRow}, true
		}
		a := &core.Action{Kind: core.ActionStartEngineer, Project: s.Project, Object: o, Key: key(s, o)}
		return core.Next{Object: o, Action: a, Row: engineerRow}, true
	}
}

// advanceScenario is the toy flow of one unit whose engineer's start, keyed
// by key, is recorded before the exploration and is not executed while a
// hold is open; the hold arrives once and is released with no time move, and
// the unit ends when its engineer submits.
func advanceScenario(t testing.TB, key startKey) modelcheck.Scenario {
	t.Helper()
	c := toyFlow{n: 1, short: true}
	r := &core.Rules{}
	for _, err := range []error{
		r.Units.Add(toyResult, flow.UnitImplementing, core.WhereOwn, resultRow, resultRule),
		r.Units.Add(toyResult, flow.UnitEnded, core.WhereOwn, resultRow, resultRule),
		r.Units.Add(toyRun, flow.UnitImplementing, core.WhereOwn, runRow, c.runRule),
		r.UnitNext.Add(flow.UnitImplementing, 1, engineerRow, heldStart(key)),
		r.TaskNext.Add(flow.TaskAwaitingUnits, 1, unitsRow, c.unitsRule),
		r.TaskNext.Add(flow.TaskVerifying, 1, endRow, endTask(endRow)),
		r.SetPrecondition(func(s *core.Snapshot, o core.ObjectRef, _ core.ActionKind) bool {
			if o.Kind == core.ObjectUnit {
				return s.Units[ids.ItemID(o.ID)].Flow.Advancing == nil
			}
			return s.Tasks[ids.ItemID(o.ID)].Advancing == nil
		}),
	} {
		if err != nil {
			t.Fatalf("registering the rules: %v", err)
		}
	}

	tu := toyUnits[0]
	info := port.ItemInfo{ID: tu.id, Kind: port.ItemKindUnit, Project: project, Task: task, Status: port.StatusStarted}
	w, err := modelcheck.NewWorld(coretest.NewSnapshot(project, t0,
		coretest.WithTask(task, flow.TaskAwaitingUnits, func(v *core.TaskView) { v.Ledger.Units = []port.ItemInfo{info} }),
		coretest.WithUnit(tu.id, flow.UnitImplementing, coretest.OfTask(task)),
	), &holdLedger{fixtureLedger: &fixtureLedger{}, holds: map[ids.ItemID][]port.Hold{}})
	if err != nil {
		t.Fatalf("new world: %v", err)
	}
	first, _ := heldStart(key)(w.Snapshot, unitRefOf(tu.id))
	if err := w.ApplyNext(first, &modelcheck.Applied{}); err != nil {
		t.Fatalf("recording the first start: %v", err)
	}

	return modelcheck.Scenario{
		Name:  "a start not executed under a hold",
		World: w,
		Rules: r,
		Stages: modelcheck.Stages{
			Routes:  toyRoutes,
			Decided: core.DecidedSet,
			Recheck: func(s *core.Snapshot, a core.Action) (bool, error) {
				return !held(s.Units[ids.ItemID(a.Object.ID)]), nil
			},
		},
		Actions: map[core.ActionKind]modelcheck.ActionModel{
			core.ActionStartEngineer: {Begin: beginRun(modelcheck.RoleEngineer), Outcomes: done},
		},
		Sources: []modelcheck.Source{{Name: "sessions", Events: sessionEvents}, {Name: "user", Events: holdEvents}},
		// At most 1.2 times the 123 worlds measured keyed by NextAdvanceKey.
		Ceiling: 147,
		Rows:    []string{resultRow, runRow, engineerRow, unitsRow, endRow},
	}
}

// holdEvents places a hold on the open unit once and releases it.
func holdEvents(w *modelcheck.World) []modelcheck.Event {
	id := toyUnits[0].id
	u := w.Snapshot.Units[id]
	var lw port.LedgerWrite
	switch {
	case u.Ledger.Status.Ended():
		return nil
	case len(u.Ledger.Holds) == 0:
		lw = port.PlaceHold{Item: id, Reason: "toy"}
	case held(u):
		lw = port.ReleaseHold{Hold: u.Ledger.Holds[0].ID}
	default:
		return nil
	}
	return []modelcheck.Event{{Label: string(lw.Op()), Apply: func(w *modelcheck.World) ([]core.Input, error) {
		_, err := w.WriteLedger(lw)
		return nil, err
	}}}
}

// TestAdvanceKeyRedoesStartNotExecuted checks that a start not executed under
// a hold and due again after the hold's release, with no time move, executes
// when keyed by the snapshot's next advance key, while keyed by its kind and
// object alone the finished record keeps it from executing and property 7
// fails.
func TestAdvanceKeyRedoesStartNotExecuted(t *testing.T) {
	sc := advanceScenario(t, nextAdvanceKey)
	st := modelcheck.Run(t, sc)
	t.Logf("keyed by NextAdvanceKey: %d worlds in %.2fs", st.States, st.Wall.Seconds())
	pinned(t, st, counts{123, 243, 13})

	sc = advanceScenario(t, kindObjectKey)
	sc.Rows = nil
	f := &failures{TB: t}
	pinned(t, modelcheck.Run(f, sc), counts{65, 121, 6})
	if len(f.errs) != 1 || !strings.Contains(f.errs[0], "property 7: ") {
		t.Fatalf("keyed by kind and object: reported %q, want one failure of property 7", f.errs)
	}
	t.Log(f.errs[0])
}

var _ modelcheck.LedgerModel = (*holdLedger)(nil)

// holdLedger is the fixture ledger with holds on units: it places and
// releases them and shows them in the units' values.
type holdLedger struct {
	*fixtureLedger
	holds map[ids.ItemID][]port.Hold
	// holdsKey is the key of the holds once worked out, until the next
	// write, as the fixture ledger keeps its own.
	holdsKey []byte
}

func (l *holdLedger) Apply(w port.LedgerWrite, now time.Time) (port.WriteResult, []port.LedgerChange, error) {
	l.key, l.holdsKey = nil, nil
	var (
		item ids.ItemID
		hold port.HoldID
		kind port.LedgerChangeKind
	)
	switch x := w.(type) {
	case port.PlaceHold:
		item, hold, kind = x.Item, port.HoldID(l.next()), port.LedgerChangeHoldPlaced
		l.holds[item] = append(slices.Clip(l.holds[item]), port.Hold{ID: hold, Item: item, Reason: x.Reason, PlacedAt: now})
	case port.ReleaseHold:
		hold, kind = x.Hold, port.LedgerChangeHoldReleased
		for id, hs := range l.holds {
			if i := slices.IndexFunc(hs, func(h port.Hold) bool { return h.ID == x.Hold }); i >= 0 {
				item, hs = id, slices.Clone(hs)
				hs[i].ReleasedAt = &now
				l.holds[id] = hs
			}
		}
		if item == "" {
			return port.WriteResult{}, nil, fmt.Errorf("hold ledger: no hold %s", x.Hold)
		}
	default:
		return l.fixtureLedger.Apply(w, now)
	}
	l.seq++
	change := port.LedgerChange{
		Number: int64(l.seq), Project: l.project(item), Item: item, Kind: kind,
		Records: []port.RecordRef{{Kind: port.RecordKindHold, ID: string(hold)}}, At: now,
	}
	return port.WriteResult{Applied: true, Changed: []ids.ItemID{item}}, []port.LedgerChange{change}, nil
}

func (l *holdLedger) Fill(s *core.Snapshot) error {
	if err := l.fixtureLedger.Fill(s); err != nil {
		return err
	}
	for id, hs := range l.holds {
		if u := s.Units[id]; u != nil {
			u.Ledger.Holds = hs
		}
	}
	return nil
}

func (l *holdLedger) Clone() modelcheck.LedgerModel {
	f, _ := l.fixtureLedger.Clone().(*fixtureLedger)
	return &holdLedger{fixtureLedger: f, holds: maps.Clone(l.holds), holdsKey: l.holdsKey}
}

func (l *holdLedger) AppendKey(buf []byte) []byte {
	if l.holdsKey == nil {
		b, err := json.Marshal(l.holds)
		if err != nil {
			panic(err)
		}
		l.holdsKey = b
	}
	return append(l.fixtureLedger.AppendKey(buf), l.holdsKey...)
}
