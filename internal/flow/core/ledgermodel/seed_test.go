package ledgermodel

import (
	"reflect"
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

const (
	unitID ids.ItemID = "u1"
	taskID ids.ItemID = "t1"
	otherC ids.ItemID = "c1"
)

var allUnitStates = []flow.UnitState{
	flow.UnitAwaitingPlan, flow.UnitPlanPending, flow.UnitAwaitingStart, flow.UnitImplementing,
	flow.UnitInReview, flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport, flow.UnitEnded,
}

// seeded seeds a new ledger from s and fills a snapshot of the same project
// that holds none of s's ledger values.
func seeded(t *testing.T, s *core.Snapshot) (*Ledger, *core.Snapshot) {
	t.Helper()
	l := New()
	if err := l.Seed(s); err != nil {
		t.Fatalf("Seed: %v", err)
	}
	out := &core.Snapshot{Project: s.Project, Now: s.Now, Reports: map[ids.ReportID]*core.ReportView{}}
	for id, r := range s.Reports {
		c := *r
		c.Tasks = nil
		out.Reports[id] = &c
	}
	if err := l.Fill(out); err != nil {
		t.Fatalf("Fill: %v", err)
	}
	return l, out
}

func versionStates(vs []port.PlanVersion) []string {
	var out []string
	for _, v := range vs {
		out = append(out, string(v.State))
	}
	return out
}

func TestSeedFillsCoretestUnits(t *testing.T) {
	for _, state := range allUnitStates {
		t.Run(string(state), func(t *testing.T) {
			s := coretest.NewSnapshot("p", t0, coretest.WithUnit(unitID, state))
			want := s.Units[unitID].Ledger
			_, out := seeded(t, s)
			v, ok := out.Units[unitID]
			if !ok {
				t.Fatalf("Fill did not add unit %s", unitID)
			}
			got := v.Ledger
			if got.Status != want.Status || got.Current != want.Current || got.ValidSubmission != want.ValidSubmission ||
				got.OnTrain != want.OnTrain || got.Project != want.Project || got.Priority != want.Priority {
				t.Errorf("values = %+v, want %+v", got, want)
			}
			if !slices.Equal(versionStates(got.Versions), versionStates(want.Versions)) {
				t.Errorf("version states = %v, want %v", versionStates(got.Versions), versionStates(want.Versions))
			}
			if (got.ValidApproval == nil) != (want.ValidApproval == nil) ||
				got.ValidApproval != nil && (got.ValidApproval.ID != want.ValidApproval.ID || !got.ValidApproval.At.Equal(want.ValidApproval.At)) {
				t.Errorf("valid approval = %+v, want %+v", got.ValidApproval, want.ValidApproval)
			}
			if (got.Issue == nil) != (want.Issue == nil) {
				t.Errorf("issue = %v, want %v", got.Issue, want.Issue)
			}
			if state == flow.UnitAwaitingStart && got.StartableAt == nil {
				t.Errorf("a unit awaiting start with no constraint is startable, StartableAt is nil")
			}
			if state == flow.UnitAwaitingPlan && got.StartableAt != nil {
				t.Errorf("a unit with no plan is not startable, StartableAt = %v", got.StartableAt)
			}
		})
	}
}

func TestSeedFillsCoretestTasks(t *testing.T) {
	cases := []struct {
		state flow.TaskState
		units []ids.ItemID
		ended bool
	}{
		{state: flow.TaskDecomposing},
		{state: flow.TaskEnded},
		{state: flow.TaskWithdrawing},
		{state: flow.TaskAwaitingUnits, units: []ids.ItemID{coretest.OtherUnit}},
		{state: flow.TaskVerifying, units: []ids.ItemID{coretest.OtherUnit}, ended: true},
	}
	for _, c := range cases {
		t.Run(string(c.state), func(t *testing.T) {
			s := coretest.NewSnapshot("p", t0, coretest.WithTask(taskID, c.state))
			want := s.Tasks[taskID].Ledger
			_, out := seeded(t, s)
			tv, ok := out.Tasks[taskID]
			if !ok {
				t.Fatalf("Fill did not add task %s", taskID)
			}
			got := tv.Ledger
			if got.Status != want.Status || got.UnitsEnded != c.ended || got.Origin != want.Origin {
				t.Errorf("values = %+v, want %+v with UnitsEnded %v", got, want, c.ended)
			}
			var units []ids.ItemID
			for _, u := range got.Units {
				units = append(units, u.ID)
			}
			if !slices.Equal(units, c.units) {
				t.Errorf("units = %v, want %v", units, c.units)
			}
			for _, u := range c.units {
				if out.Units[u] == nil || out.Units[u].Ledger.Task != taskID {
					t.Errorf("Fill did not add the task's unit %s with its task", u)
				}
			}
		})
	}
}

func TestSeedConstraintsAndHolds(t *testing.T) {
	s := coretest.NewSnapshot("p", t0, coretest.WithUnit(unitID, flow.UnitImplementing,
		coretest.DependsOn(otherC), coretest.WaitsOn("c2"),
		coretest.HoldNaming("c3", false), coretest.HoldNaming("c4", true)))
	_, out := seeded(t, s)
	uv, ok := out.Units[unitID]
	if !ok {
		t.Fatalf("Fill did not add unit %s", unitID)
	}
	got := uv.Ledger
	if len(got.Dependencies) != 1 || got.Dependencies[0].Value != port.ConstraintValueNotMet ||
		got.Dependencies[0].Dependency.Counterpart != otherC || got.Dependencies[0].Dependency.Until != port.UntilSubmitted {
		t.Errorf("dependencies = %+v", got.Dependencies)
	}
	if len(got.Waits) != 1 || got.Waits[0].Value != port.ConstraintValueNotMet || got.Waits[0].Dependency.Counterpart != "c2" {
		t.Errorf("waits = %+v", got.Waits)
	}
	if len(got.Holds) != 2 || got.Holds[0].ReleasedAt != nil || got.Holds[1].ReleasedAt == nil ||
		got.Holds[0].Counterpart != "c3" || got.Holds[1].Counterpart != "c4" {
		t.Errorf("holds = %+v", got.Holds)
	}
	if got.StartableAt != nil {
		t.Errorf("StartableAt = %v with an unmet wait", got.StartableAt)
	}
	if out.Units[otherC] == nil || out.Units[otherC].Ledger.Status != port.StatusRegistered {
		t.Errorf("the counterpart was not added as a registered unit: %+v", out.Units[otherC])
	}
}

func TestSeedWorkItemDependencies(t *testing.T) {
	s := coretest.NewSnapshot("p", t0, coretest.WithUnit(unitID, flow.UnitImplementing, coretest.WorkItemDependsOn("w1", otherC)))
	_, out := seeded(t, s)
	got := out.Units[unitID].Ledger.WorkItemDependencies
	if len(got) != 1 || got[0].Dependency.Waiting != "w1" || got[0].Dependency.Counterpart != otherC || got[0].Value != port.ConstraintValueNotMet {
		t.Errorf("work item dependencies = %+v", got)
	}
}

func TestSeedMetConstraintOfAbsentCounterpart(t *testing.T) {
	s := coretest.NewSnapshot("p", t0, coretest.WithUnit(unitID, flow.UnitImplementing, coretest.DependsOn(otherC), coretest.WaitsOn("c2")))
	u := s.Units[unitID]
	u.Ledger.Dependencies[0].Value = port.ConstraintValueMet
	u.Ledger.Waits[0].Value = port.ConstraintValueNeverMet
	_, out := seeded(t, s)
	uv, ok := out.Units[unitID]
	if !ok || len(uv.Ledger.Dependencies) != 1 || len(uv.Ledger.Waits) != 1 {
		t.Fatalf("Fill did not add the unit with its constraints: %+v", uv)
	}
	got := uv.Ledger
	if got.Dependencies[0].Value != port.ConstraintValueMet || got.Waits[0].Value != port.ConstraintValueNeverMet {
		t.Errorf("values = %v and %v, want met and never-met", got.Dependencies[0].Value, got.Waits[0].Value)
	}
}

func TestSeedRefuses(t *testing.T) {
	cases := map[string]func(s *core.Snapshot){
		"met dependency on a counterpart the snapshot holds that has not reached it": func(s *core.Snapshot) {
			s.Units[unitID].Ledger.Dependencies[0].Value = port.ConstraintValueMet
			s.Units[unitID].Ledger.Dependencies[0].Dependency.Counterpart = "u2"
			s.Units["u2"] = &core.UnitView{Ledger: port.UnitValues{ID: "u2", Project: "p", Status: port.StatusRegistered}}
		},
		"met work item dependency that the counterpart has not reached": func(s *core.Snapshot) {
			l := &s.Units[unitID].Ledger
			l.OpenWorkItems = []ids.ItemID{"w1"}
			l.WorkItemDependencies = []port.DependencyValue{{
				Dependency:      port.Dependency{Kind: port.ConstraintKindDependency, Waiting: "w1", Counterpart: "u2", Until: port.UntilSubmitted, Blocks: port.BlocksStart},
				Value:           port.ConstraintValueMet,
				CounterpartKind: port.ItemKindUnit, CounterpartProject: "p",
			}}
			s.Units["u2"] = &core.UnitView{Ledger: port.UnitValues{ID: "u2", Project: "p", Status: port.StatusRegistered}}
		},
		"current version that is not listed": func(s *core.Snapshot) {
			s.Units[unitID].Ledger.Current = 3
		},
		"approval of a submission the unit lacks": func(s *core.Snapshot) {
			s.Units[unitID].Ledger.ValidApproval = &port.Approval{ID: "a", Submission: "nothing"}
		},
		"open issues without a submission": func(s *core.Snapshot) {
			s.Units[unitID].Ledger.OpenIssues = []port.ReviewIssue{{ID: "i"}}
		},
		"status that events cannot give": func(s *core.Snapshot) {
			s.Units[unitID].Ledger.Status = "odd"
		},
		"hold of another item": func(s *core.Snapshot) {
			s.Units[unitID].Ledger.Holds = []port.Hold{{ID: "h", Item: "other"}}
		},
		"counterpart without a kind": func(s *core.Snapshot) {
			s.Units[unitID].Ledger.Waits[0].CounterpartKind = ""
			s.Units[unitID].Ledger.Waits[0].Dependency.Counterpart = "zz"
		},
		"project pending item about an item": func(s *core.Snapshot) {
			s.ProjectView.Pendings = []port.PendingValue{{ID: "q", Subject: port.PendingSubject{Project: "p", Item: unitID}}}
		},
		"project pending item of another project": func(s *core.Snapshot) {
			s.ProjectView.Pendings = []port.PendingValue{{ID: "q", Subject: port.PendingSubject{Project: "other", Credential: "NPM"}}}
		},
	}
	for name, edit := range cases {
		t.Run(name, func(t *testing.T) {
			s := coretest.NewSnapshot("p", t0, coretest.WithUnit(unitID, flow.UnitImplementing,
				coretest.DependsOn(otherC), coretest.WaitsOn("c2")))
			edit(s)
			if err := New().Seed(s); err == nil {
				t.Fatalf("Seed accepted a snapshot with a %s", name)
			}
		})
	}
	t.Run("a task that started", func(t *testing.T) {
		s := coretest.NewSnapshot("p", t0, coretest.WithTask(taskID, flow.TaskDecomposing))
		s.Tasks[taskID].Ledger.Status = port.StatusStarted
		if err := New().Seed(s); err == nil {
			t.Fatal("Seed accepted a started task")
		}
	})
}

func TestSeedReplacesAndKeepsAfterError(t *testing.T) {
	l, _ := seeded(t, coretest.NewSnapshot("p", t0, coretest.WithUnit(unitID, flow.UnitImplementing)))
	first := string(l.AppendKey(nil))
	if err := l.Seed(coretest.NewSnapshot("p", t0, coretest.WithUnit("u9", flow.UnitApproved))); err != nil {
		t.Fatal(err)
	}
	if _, err := l.unitValues(unitID); err == nil {
		t.Errorf("a second Seed kept the unit of the first")
	}
	if string(l.AppendKey(nil)) == first {
		t.Errorf("a second Seed left the key unchanged")
	}
	before := string(l.AppendKey(nil))
	bad := coretest.NewSnapshot("p", t0, coretest.WithUnit("u8", flow.UnitImplementing))
	bad.Units["u8"].Ledger.Current = 7
	if l.Seed(bad) == nil {
		t.Fatal("Seed accepted a bad snapshot")
	}
	if string(l.AppendKey(nil)) != before {
		t.Errorf("a refused Seed changed the ledger")
	}
}

func TestFillAddsViewsAndReportTasks(t *testing.T) {
	s := coretest.NewSnapshot("p", t0,
		coretest.WithReport("r1", flow.ReportAccepted),
		coretest.WithReport("r2", flow.ReportAccepted),
		coretest.WithTask("t2", flow.TaskDecomposing),
		coretest.WithTask("t1", flow.TaskDecomposing),
		coretest.WithTask("t3", flow.TaskDecomposing))
	s.Tasks["t1"].Ledger.Origin = port.Origin{Report: "r1"}
	s.Tasks["t2"].Ledger.Origin = port.Origin{Report: "r1"}
	s.Tasks["t3"].Ledger.Origin = port.Origin{Report: "r2"}
	l, _ := seeded(t, s)

	target := coretest.NewSnapshot("p", t0, coretest.WithReport("r1", flow.ReportAccepted), coretest.WithReport("r2", flow.ReportAccepted))
	target.Reports["r1"].Tasks = []ids.ItemID{"stale"}
	kept := &core.TaskView{ArchitectReturned: true}
	target.Tasks = map[ids.ItemID]*core.TaskView{"t1": kept}
	if err := l.Fill(target); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(target.Reports["r1"].Tasks, []ids.ItemID{"t1", "t2"}) || !slices.Equal(target.Reports["r2"].Tasks, []ids.ItemID{"t3"}) {
		t.Errorf("report tasks = %v and %v", target.Reports["r1"].Tasks, target.Reports["r2"].Tasks)
	}
	if target.Tasks["t1"] != kept || !kept.ArchitectReturned || kept.Ledger.ID != "t1" {
		t.Errorf("Fill did not set the ledger values of the task view it found: %+v", kept)
	}
	if target.Tasks["t2"] == nil || target.Units == nil {
		t.Errorf("Fill did not add the tasks it lacks or the unit map")
	}
}

func TestClone(t *testing.T) {
	l, _ := seeded(t, coretest.NewSnapshot("p", t0, coretest.WithUnit(unitID, flow.UnitImplementing)))
	c := l.Clone()
	if string(c.AppendKey(nil)) != string(l.AppendKey(nil)) {
		t.Fatal("a clone has another key than its original")
	}
	before := string(l.AppendKey(nil))
	_, _, err := c.Apply(port.RecordEvent{Item: unitID, Payload: port.PayloadFor(port.EventCancelled), By: by}, t0.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if string(l.AppendKey(nil)) != before {
		t.Errorf("a write to the clone changed the original")
	}
	if string(c.AppendKey(nil)) == before {
		t.Errorf("a write to the clone left its key unchanged")
	}
	if v, _ := l.unitValues(unitID); v.Status != port.StatusStarted {
		t.Errorf("original status = %s after the clone's write", v.Status)
	}
}

func TestAppendKey(t *testing.T) {
	build := func() *Ledger {
		s := coretest.NewSnapshot("p", t0,
			coretest.WithUnit(unitID, flow.UnitOnTrain, coretest.DependsOn(otherC), coretest.HoldNaming("c3", true)),
			coretest.WithUnit("u2", flow.UnitInReview),
			coretest.WithTask(taskID, flow.TaskAwaitingUnits))
		l, _ := seeded(t, s)
		return l
	}
	a, b := build(), build()
	ka := string(a.AppendKey([]byte("prefix")))
	if !strings.HasPrefix(ka, "prefix") || ka != string(b.AppendKey([]byte("prefix"))) {
		t.Fatalf("keys of equal ledgers differ or lose the prefix")
	}
	for range 20 {
		if string(build().AppendKey([]byte("prefix"))) != ka {
			t.Fatal("the key depends on map order")
		}
	}
	if _, _, err := b.Apply(port.RecordEvent{Item: "u2", Payload: port.PayloadFor(port.EventCancelled), By: by}, t0.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if string(b.AppendKey([]byte("prefix"))) == ka {
		t.Error("a write did not change the key")
	}
	other, _ := seeded(t, coretest.NewSnapshot("p", t0, coretest.WithUnit(unitID, flow.UnitApproved)))
	if string(other.AppendKey(nil)) == string(New().AppendKey(nil)) {
		t.Error("a seeded ledger has the key of an empty one")
	}
}

func TestSeedInModelWorld(t *testing.T) {
	s := coretest.NewSnapshot("p", t0,
		coretest.WithUnit(unitID, flow.UnitApproved), coretest.WithTask(taskID, flow.TaskDecomposing))
	w, err := modelcheck.NewWorld(s, New())
	if err != nil {
		t.Fatalf("NewWorld: %v", err)
	}
	if w.Snapshot.Units[unitID] == nil {
		t.Fatal("the world lacks the unit")
	}
	if got := w.Snapshot.Units[unitID].Ledger; got.Status != port.StatusStarted || got.ValidApproval == nil {
		t.Errorf("world unit = %+v", got)
	}
	c := w.Clone()
	if string(c.AppendKey(nil)) != string(w.AppendKey(nil)) {
		t.Error("a cloned world has another key")
	}
}

// TestFillProjectPendings seeds a pending item about the project itself and
// raises another and one about a unit: Fill lists the two about the project,
// and still both, with the answer and the withdrawal, once one is answered
// and the other withdrawn, as the ledger's ProjectPendings does. The port
// leaves their order open, so they are compared by id.
func TestFillProjectPendings(t *testing.T) {
	byID := func(v []port.PendingValue) []port.PendingValue {
		out := slices.Clone(v)
		slices.SortFunc(out, func(a, b port.PendingValue) int { return strings.Compare(string(a.ID), string(b.ID)) })
		return out
	}
	seededItem := port.PendingValue{
		ID: "q-seeded", Subject: port.PendingSubject{Project: "p", Credential: "NPM"},
		Kind: port.PendingKindBlocker, Stops: port.PendingStopsAction, RaisedAt: t0,
	}
	s := coretest.NewSnapshot("p", t0, coretest.WithUnit(unitID, flow.UnitImplementing),
		coretest.WithProjectView(func(v *core.ProjectView) { v.Pendings = []port.PendingValue{seededItem} }))
	l, out := seeded(t, s)
	if !reflect.DeepEqual(out.ProjectView.Pendings, []port.PendingValue{seededItem}) {
		t.Fatalf("pending items after Seed = %+v", out.ProjectView.Pendings)
	}
	raise := func(subject port.PendingSubject) ids.PendingID {
		t.Helper()
		r, _, err := l.Apply(port.RaisePending{
			Subject: subject, Kind: port.PendingKindBlocker, Stops: port.PendingStopsAction,
			Question: "placed?", Background: "missing", Options: []string{"placed"}, By: by,
		}, t0)
		if err != nil {
			t.Fatalf("raise: %v", err)
		}
		return r.Pending
	}
	raised := raise(port.PendingSubject{Project: "p", Credential: "PIP"})
	raise(port.PendingSubject{Project: "p", Item: unitID})
	if err := l.Fill(out); err != nil {
		t.Fatal(err)
	}
	var got []ids.PendingID
	for _, p := range byID(out.ProjectView.Pendings) {
		got = append(got, p.ID)
	}
	if wantIDs := []ids.PendingID{seededItem.ID, raised}; !slices.Equal(got, slices.Sorted(slices.Values(wantIDs))) {
		t.Fatalf("pending items about the project = %v, want %v", got, wantIDs)
	}
	want := byID(out.ProjectView.Pendings)
	answeredAt := t0.Add(time.Minute)
	for i := range want {
		switch want[i].ID {
		case seededItem.ID:
			want[i].Answered, want[i].AnsweredAt, want[i].Answer = true, &answeredAt, "placed"
		case raised:
			want[i].Withdrawn = true
		}
	}
	if _, _, err := l.Apply(port.AnswerPending{Pending: seededItem.ID, Text: "placed", By: by}, answeredAt); err != nil {
		t.Fatalf("answer: %v", err)
	}
	if _, _, err := l.Apply(port.WithdrawPending{Pending: raised, By: by}, answeredAt); err != nil {
		t.Fatalf("withdraw: %v", err)
	}
	if err := l.Fill(out); err != nil {
		t.Fatal(err)
	}
	if got := byID(out.ProjectView.Pendings); !reflect.DeepEqual(got, want) {
		t.Errorf("pending items about the project = %+v\nwant %+v", got, want)
	}
}
