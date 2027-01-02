package modelcheck_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
)

// skipWaiting is core.DecidedSet without the units waiting to start that the
// input is not about: it misses the unit the quota lets start when the
// running one submits (design-flow "处理一条输入").
func skipWaiting(s *core.Snapshot, in core.Input, objs []core.ObjectRef, reg core.Registered, rel core.Relations) core.Decided {
	d := core.DecidedSet(s, in, objs, reg, rel)
	d.Items = slices.DeleteFunc(d.Items, func(id ids.ItemID) bool {
		state, err := s.UnitState(id)
		return err == nil && state == flow.UnitAwaitingStart && !slices.Contains(objs, unitRefOf(id))
	})
	return d
}

// TestAgreement checks the comparison of the decided set of design-flow
// "处理一条输入" with deciding every open object on the short flow of two
// units: core.DecidedSet agrees; a decided set that misses the waiting unit
// is reported naming it, with the shortest trace; with the comparison
// switched off, property 7 finds the unit stuck.
func TestAgreement(t *testing.T) {
	pinned(t, modelcheck.Run(t, toyFlow{n: 2, short: true}.scenario(t)), counts{115, 290, 14})
	waiting := string(toyUnits[1].id)
	pinned(t, planted(t, toyFlow{n: 2, short: true, decided: skipWaiting}.scenario(t),
		"next steps only over every open object: unit "+waiting, 3), counts{6, 6, 3})
	off := toyFlow{n: 2, short: true, decided: skipWaiting}.scenario(t)
	off.NoAgreement = true
	pinned(t, planted(t, off, "property 7: unit "+waiting+" is open", 4), counts{10, 11, 4})
}

// TestAgreementNeedsDecidedSet checks that a scenario with the agreement
// check on and no decided set to compare is refused, while one with the
// check off runs.
func TestAgreementNeedsDecidedSet(t *testing.T) {
	sc := toyFlow{n: 2, short: true}.scenario(t)
	sc.Stages.Decided = nil
	f := &failures{TB: t}
	modelcheck.Run(f, sc)
	want := "the agreement check needs Stages.Decided"
	if len(f.errs) != 1 || !strings.Contains(f.errs[0], want) {
		t.Errorf("reported %q, want one failure with %q", f.errs, want)
	}
	sc.NoAgreement = true
	pinned(t, modelcheck.Run(t, sc), counts{115, 290, 14})
}

// TestModelObjectsValid checks that every object the model decides again, for
// every open object, a whole project, a decided set and a restart, passes
// core.ObjectRef.Validate: the project is written with an empty ID, as the
// decided set and the action records write it.
func TestModelObjectsValid(t *testing.T) {
	s := coretest.NewSnapshot(project, t0,
		coretest.WithTask(task, flow.TaskAwaitingUnits),
		coretest.WithUnit(unit, flow.UnitImplementing, coretest.OfTask(task)),
		coretest.WithReport(report, flow.ReportTriaging),
		coretest.WithFault("main", core.FaultInvestigating),
	)
	w, err := modelcheck.NewWorld(s, &fixtureLedger{})
	if err != nil {
		t.Fatalf("new world: %v", err)
	}
	w.Pending = []core.Input{revisit}
	w.Budgets = map[string]int{modelcheck.ClassRestart: 1}
	m := quiet()
	for _, d := range []*core.Decided{nil, {Whole: true}, {Items: []ids.ItemID{unit, task}, Reports: []ids.ReportID{report}, Dispatcher: true}} {
		m.Stages.Decided = nil
		if d != nil {
			m.Stages.Decided = func(*core.Snapshot, core.Input, []core.ObjectRef, core.Registered, core.Relations) core.Decided {
				return *d
			}
		}
		for _, mv := range moves(t, m, w) {
			if len(mv.Step.Objects) == 0 {
				t.Errorf("%s decided nothing", mv.Label)
			}
			for _, o := range mv.Step.Objects {
				if err := o.Validate(); err != nil {
					t.Errorf("%s decided %+v: %v", mv.Label, o, err)
				}
			}
		}
	}
}
