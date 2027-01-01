package core_test

import (
	"math"
	"strconv"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
)

const (
	advProject ids.ProjectID = "0190a0b2-0000-7000-8000-000000000a01"
	advOther   ids.ProjectID = "0190a0b2-0000-7000-8000-000000000a02"
	advUnit    ids.ItemID    = "0190a0b2-0000-7000-8000-000000000a03"
	advTask    ids.ItemID    = "0190a0b2-0000-7000-8000-000000000a04"
	advReport  ids.ReportID  = "0190a0b2-0000-7000-8000-000000000a05"
)

var projectRef = core.ObjectRef{Kind: core.ObjectProject}

// TestAdvanceKey checks that the keys of advancing actions differ in each of
// the kind, the project, the object and the count, that each is a valid key
// an action takes, at most 232 bytes long for every advancing kind about its
// object with the longest count, and that a count below 1 gives no key.
func TestAdvanceKey(t *testing.T) {
	unit := core.ObjectRef{Kind: core.ObjectUnit, ID: string(advUnit)}
	other := core.ObjectRef{Kind: core.ObjectUnit, ID: string(advTask)}
	sameID := core.ObjectRef{Kind: core.ObjectTask, ID: string(advUnit)}
	seen := map[ids.IdempotencyKey]string{}
	for _, kind := range []core.ActionKind{core.ActionStartEngineer, core.ActionStartReview} {
		for _, project := range []ids.ProjectID{advProject, advOther} {
			for _, object := range []core.ObjectRef{unit, other, sameID, projectRef} {
				for _, n := range []int{1, 2, 12} {
					key := core.AdvanceKey(kind, project, object, n)
					args := string(kind) + " " + string(project) + " " + string(object.Kind) + " " + object.ID + " " + strconv.Itoa(n)
					if _, err := ids.ParseKey(string(key)); err != nil {
						t.Errorf("AdvanceKey(%s) = %q: %v", args, key, err)
					}
					if prev, ok := seen[key]; ok {
						t.Errorf("AdvanceKey(%s) = %q, as for %s", args, key, prev)
					}
					seen[key] = args
				}
			}
		}
	}

	for _, kind := range core.ActionKind("").Values() {
		props := kind.Props()
		if !props.Advancing {
			continue
		}
		object := core.ObjectRef{Kind: props.Object, ID: string(advTask)}
		if props.Object == core.ObjectProject {
			object = projectRef
		}
		a := core.Action{Kind: kind, Project: advProject, Object: object, Key: core.AdvanceKey(kind, advProject, object, math.MaxInt)}
		if err := a.Validate(); err != nil || len(a.Key) > 232 {
			t.Errorf("the longest key of %s is %q, %d bytes: %v; want a valid key of at most 232 bytes", kind, a.Key, len(a.Key), err)
		}
	}

	for _, n := range []int{0, -1} {
		key := core.AdvanceKey(core.ActionStartEngineer, advProject, unit, n)
		a := core.Action{Kind: core.ActionStartEngineer, Project: advProject, Object: unit, Key: key}
		if key != "" || a.Validate() == nil {
			t.Errorf("AdvanceKey with count %d = %q, want an empty key Action.Validate refuses", n, key)
		}
	}
}

// TestSnapshotNextAdvanceKey checks that the next key about a unit, a task, a
// report and the project is AdvanceKey with the project of the snapshot and
// one more than the object's Advanced, and that there is none about an object
// the snapshot does not hold or for a kind that does not advance.
func TestSnapshotNextAdvanceKey(t *testing.T) {
	s := coretest.NewSnapshot(advProject, time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC),
		coretest.WithUnit(advUnit, flow.UnitImplementing, func(u *core.UnitView) { u.Flow.Advanced = 2 }),
		coretest.WithTask(advTask, flow.TaskAwaitingUnits),
		coretest.WithReport(advReport, flow.ReportTriaging, func(r *core.ReportView) { r.Advanced = 5 }),
		coretest.WithProjectView(func(p *core.ProjectView) { p.Advanced = 7 }),
	)
	unit := core.ObjectRef{Kind: core.ObjectUnit, ID: string(advUnit)}
	task := core.ObjectRef{Kind: core.ObjectTask, ID: string(advTask)}
	report := core.ObjectRef{Kind: core.ObjectReport, ID: string(advReport)}
	for _, c := range []struct {
		kind   core.ActionKind
		object core.ObjectRef
		n      int
	}{
		{core.ActionStartEngineer, unit, 3},
		{core.ActionStartArchitect, task, 1},
		{core.ActionStartTriage, report, 6},
		{core.ActionStartDispatcher, projectRef, 8},
	} {
		want := core.AdvanceKey(c.kind, advProject, c.object, c.n)
		if got := s.NextAdvanceKey(c.kind, c.object); got != want || got == "" {
			t.Errorf("NextAdvanceKey(%s, %s) = %q, want %q", c.kind, c.object.Kind, got, want)
		}
	}
	for name, c := range map[string]struct {
		kind   core.ActionKind
		object core.ObjectRef
	}{
		"a unit not in the snapshot": {core.ActionStartEngineer, core.ObjectRef{Kind: core.ObjectUnit, ID: string(advTask)}},
		"a requirement":              {core.ActionCheckRequirement, core.ObjectRef{Kind: core.ObjectRequirement, ID: string(advTask)}},
		"stop-run":                   {core.ActionStopRun, core.ObjectRef{Kind: core.ObjectSession, ID: string(advTask)}},
		"stop-run about the unit":    {core.ActionStopRun, unit},
	} {
		if got := s.NextAdvanceKey(c.kind, c.object); got != "" {
			t.Errorf("NextAdvanceKey of %s = %q, want none", name, got)
		}
	}
}
