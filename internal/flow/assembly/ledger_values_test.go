package assembly

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertest"
)

func hour(n int) time.Time { return readAt.Add(time.Duration(n) * time.Hour) }

func timePtr(t time.Time) *time.Time { return &t }

// valuesWorld is what the scripted ledger answers: two units, two tasks and
// the records around them, with the values the adapter must give.
type valuesWorld struct {
	fake     *ledgertest.Fake
	units    []port.UnitValues
	tasks    []port.TaskValues
	depKey   ledger.ConstraintKey
	calledBy map[string]int
}

func newValuesWorld() *valuesWorld {
	w := &valuesWorld{fake: &ledgertest.Fake{}, calledBy: map[string]int{}}
	depUnit := ledger.ConstraintKey{Kind: ledger.ConstraintDependency, Waiting: "unit-1", Counterpart: "unit-3", Until: ledger.UntilApproved, Blocks: ledger.BlocksStart}
	depWork := ledger.ConstraintKey{Kind: ledger.ConstraintDependency, Waiting: "unit-1", Counterpart: "work-1", Until: ledger.UntilStarted, Blocks: ledger.BlocksPlan}
	workDepB := ledger.ConstraintKey{Kind: ledger.ConstraintDependency, Waiting: "work-2", Counterpart: "unit-3", Until: ledger.UntilStarted, Blocks: ledger.BlocksStart}
	workDepA := ledger.ConstraintKey{Kind: ledger.ConstraintDependency, Waiting: "work-1", Counterpart: "unit-3", Until: ledger.UntilApproved, Blocks: ledger.BlocksStart}
	workDepA2 := ledger.ConstraintKey{Kind: ledger.ConstraintDependency, Waiting: "work-1", Counterpart: "unit-3", Until: ledger.UntilStarted, Blocks: ledger.BlocksStart}
	wait := ledger.ConstraintKey{Kind: ledger.ConstraintWait, Waiting: "unit-1", Counterpart: "task-3"}
	w.depKey = depUnit

	unit1 := ledgerItem("unit-1", ledger.ItemUnit, "proj-a", "task-1", "task-1", ledger.StatusStarted)
	unit1.Unit = &ledger.UnitFields{Priority: ledger.PriorityHigh, Urgent: true, Theme: true, Fix: true, IntroducedBy: &ledger.IntroducedBy{Units: []ids.ItemID{"unit-0"}}}
	unit1.Issue = &ledger.IssueRef{Ref: "#7", Link: "https://example.test/7"}
	unit2 := ledgerItem("unit-2", ledger.ItemUnit, "proj-b", "task-2", "task-2", ledger.StatusRegistered)
	unit2.Unit = &ledger.UnitFields{Priority: ledger.PriorityNormal}
	task1 := ledgerItem("task-1", ledger.ItemTask, "proj-a", "", "task-1", ledger.StatusStarted)
	task1.Reopened = true
	task1.ItemRecord.Task = &ledger.TaskFields{Origin: ledger.Origin{Requirement: "req-1"}, Scope: "scope", DoneCriteria: "done", TargetBranch: "main", Interfaces: "ifaces"}
	task1.Issue = &ledger.IssueRef{Ref: "#3", Link: "https://example.test/3"}
	task2 := ledgerItem("task-2", ledger.ItemTask, "proj-b", "", "task-2", ledger.StatusRegistered)
	task2.ItemRecord.Task = &ledger.TaskFields{Origin: ledger.Origin{Report: "rep-1"}}
	counterparts := map[ids.ItemID]ledger.Item{
		"unit-3": ledgerItem("unit-3", ledger.ItemUnit, "proj-c", "task-9", "task-9", ledger.StatusStarted),
		"work-1": ledgerItem("work-1", ledger.ItemWorkItem, "proj-a", "unit-1", "task-1", ledger.StatusStarted),
		"task-3": ledgerItem("task-3", ledger.ItemTask, "proj-b", "", "task-3", ledger.StatusStarted),
	}
	all := map[ids.ItemID]ledger.Item{"unit-1": unit1, "unit-2": unit2, "task-1": task1, "task-2": task2}
	for id, it := range counterparts {
		all[id] = it
	}

	version := ledger.PlanVersion{
		PlanVersionRecord: ledger.PlanVersionRecord{Item: "unit-1", Version: 1, CopyPath: "plans/1.md", Digest: "d1", NeedsWorktree: true, ChangesCode: true, Credentials: []string{"cred-a"}, RegisteredAt: hour(2)},
		State:             ledger.PlanVersionStateCurrent,
	}
	issue := ledger.ReviewIssue{ID: "i1", Owner: ledger.IssueOwnerPlan, Text: "fix the plan"}
	approval := ledger.Approval{ID: "ap-1", Submission: "sub-b", At: hour(9)}
	subA := ledger.Submission{
		SubmissionRecord: ledger.SubmissionRecord{ID: "sub-a", Unit: "unit-1", PlanVersion: 1, RegisteredAt: hour(3)},
		Returns: []ledger.Return{
			{Event: "ev-1", At: hour(4), Kind: ledger.ReturnKindReview, Issues: []ledger.ReviewIssue{issue}},
			{Event: "ev-3", At: hour(8), Kind: ledger.ReturnKindReReview},
		},
	}
	subB := ledger.Submission{
		SubmissionRecord: ledger.SubmissionRecord{
			ID: "sub-b", Unit: "unit-1", PlanVersion: 1, Commits: &ledger.CommitRange{Base: "b1", Tip: "t1"},
			Evidence: &ledger.Artifact{Path: "e.md", Digest: "de"}, Report: &ledger.Artifact{Path: "r.md", Digest: "dr"},
			Export: &ledger.Artifact{Path: "x.md", Digest: "dx"}, Size: &ledger.ChangeSize{Files: 2, CodeAdded: 3, DocDeleted: 4},
			RegisteredAt: hour(5),
		},
		Returns:   []ledger.Return{{Event: "ev-2", At: hour(6), Kind: ledger.ReturnKindReview}},
		Approvals: []ledger.Approval{approval},
	}
	subDeleted := ledger.Submission{
		SubmissionRecord: ledger.SubmissionRecord{ID: "sub-c", Unit: "unit-1", PlanVersion: 1, RegisteredAt: hour(7)},
		Deleted:          true,
		Returns:          []ledger.Return{{Event: "ev-9", At: hour(7), Kind: ledger.ReturnKindReview}},
	}
	plans := map[ids.ItemID]ledger.ItemPlans{
		"unit-1": {
			Item: "unit-1", Versions: []ledger.PlanVersion{version}, Current: 1,
			Submissions: []ledger.Submission{subA, subB, subDeleted}, ValidSubmission: "sub-b", ValidApproval: &approval,
			OpenIssues: []ledger.ReviewIssue{issue}, OnTrain: true,
		},
		"unit-2": {Item: "unit-2"},
		"task-1": {Item: "task-1", Versions: []ledger.PlanVersion{version}, Current: 1},
		"task-2": {Item: "task-2"},
	}
	holdOpen := ledger.HoldRecord{ID: "hold-1", Item: "unit-1", Reason: "waits", Detail: "why", Counterpart: "unit-3", Awaiting: ledger.HoldAwaiting{Pending: "pend-1", Change: "change"}, PlacedAt: hour(3)}
	holdDone := ledger.HoldRecord{ID: "hold-2", Item: "unit-1", Reason: "waits", PlacedAt: hour(4), Released: &ledger.Removal{At: hour(5), Reason: "done"}}
	taskHold := ledger.HoldRecord{ID: "hold-3", Item: "task-1", Reason: "checks", PlacedAt: hour(3)}
	pendingUnit := ledger.PendingRecord{
		ID: "pend-1", Subject: ledger.PendingSubject{Project: "proj-a", Item: "unit-1"}, Kind: ledger.PendingKindBlocker, Raiser: "run-1",
		Stops: ledger.PendingStopsItem, RaisedAt: hour(3), Answer: &ledger.PendingAnswer{At: hour(4), Text: "go"},
	}
	pendingTask := ledger.PendingRecord{
		ID: "pend-2", Subject: ledger.PendingSubject{Project: "proj-a", Item: "task-1"}, Kind: ledger.PendingKindDecision,
		Stops: ledger.PendingStopsAction, RaisedAt: hour(3), Withdrawn: &ledger.Removal{At: hour(4)},
	}
	pendingProject := ledger.PendingRecord{ID: "pend-3", Subject: ledger.PendingSubject{Project: "proj-a"}, Kind: ledger.PendingKindDecision, Stops: ledger.PendingStopsAction, RaisedAt: hour(3)}
	pendingOther := ledger.PendingRecord{ID: "pend-4", Subject: ledger.PendingSubject{Project: "proj-a", Item: "unit-7"}, Kind: ledger.PendingKindDecision, Stops: ledger.PendingStopsAction, RaisedAt: hour(3)}

	w.fake.ItemsFunc = func(_ context.Context, _ *gorm.DB, in []ids.ItemID) ([]ledger.Item, error) {
		out := make([]ledger.Item, 0, len(in))
		for _, id := range in {
			it, ok := all[id]
			if !ok {
				return nil, &ledger.NotFoundError{Kind: ledger.RecordKindItem, ID: string(id)}
			}
			out = append(out, it)
		}
		return out, nil
	}
	w.fake.PlansFunc = func(_ context.Context, _ *gorm.DB, in []ids.ItemID) ([]ledger.ItemPlans, error) {
		var out []ledger.ItemPlans
		for _, id := range in {
			out = append(out, plans[id])
		}
		return out, nil
	}
	w.fake.StartableAtFunc = func(context.Context, *gorm.DB, []ids.ItemID) (map[ids.ItemID]time.Time, error) {
		return map[ids.ItemID]time.Time{"unit-1": hour(10)}, nil
	}
	w.fake.ConstraintsFunc = func(context.Context, *gorm.DB, ledger.ConstraintFilter) ([]ledger.Constraint, error) {
		return []ledger.Constraint{
			{ConstraintRecord: ledger.ConstraintRecord{Key: depUnit, Reason: "needs it", RegisteredAt: hour(4)}, Value: ledger.NotMet},
			{ConstraintRecord: ledger.ConstraintRecord{Key: depWork, RegisteredAt: hour(3)}, Value: ledger.Met},
			{ConstraintRecord: ledger.ConstraintRecord{Key: wait, Reason: "waits", RegisteredAt: hour(5)}, Value: ledger.NeverMet},
			{ConstraintRecord: ledger.ConstraintRecord{Key: workDepB, Reason: "later", RegisteredAt: hour(6)}, Value: ledger.Met},
			{ConstraintRecord: ledger.ConstraintRecord{Key: workDepA, RegisteredAt: hour(8)}, Value: ledger.NotMet},
			{ConstraintRecord: ledger.ConstraintRecord{Key: workDepA2, Reason: "first", RegisteredAt: hour(7)}, Value: ledger.NotMet},
		}, nil
	}
	w.fake.HoldsFunc = func(context.Context, *gorm.DB, ledger.HoldFilter) ([]ledger.HoldRecord, error) {
		return []ledger.HoldRecord{holdOpen, holdDone, taskHold}, nil
	}
	w.fake.TaskVerdictsFunc = func(_ context.Context, _ *gorm.DB, in []ids.ItemID) ([]ledger.TaskVerdict, error) {
		yes := true
		verdicts := map[ids.ItemID]ledger.TaskVerdict{
			"task-1": {Task: "task-1", NoMoreUnits: true, Verification: &yes, UnitsEnded: true},
			"task-2": {Task: "task-2"},
		}
		var out []ledger.TaskVerdict
		for _, id := range in {
			out = append(out, verdicts[id])
		}
		return out, nil
	}
	w.fake.EventsFunc = func(_ context.Context, _ *gorm.DB, in []ids.ItemID) ([]ledger.EventRecord, error) {
		arranged := func(id ids.EventID, seq int, at time.Time, deleted bool) ledger.EventRecord {
			e := ledger.EventRecord{ID: id, Item: "unit-1", Seq: seq, Kind: ledger.EventDependencyArranged, Payload: ledger.DependencyArranged{Dependency: depUnit}, At: at}
			if deleted {
				e.Deleted = &ledger.Deletion{At: at}
			}
			return e
		}
		mark := func(id ids.EventID, seq int) ledger.EventRecord {
			return ledger.EventRecord{ID: id, Item: "unit-1", Seq: seq, At: hour(seq)}
		}
		var out []ledger.EventRecord
		for _, id := range in {
			switch id {
			case "unit-1":
				out = append(out, mark("ev-1", 3), arranged("ev-a", 4, hour(9), false), mark("ev-2", 6), mark("ev-3", 7),
					arranged("ev-b", 8, hour(10), false), arranged("ev-c", 9, hour(11), true))
			case "work-2":
				out = append(out, ledger.EventRecord{ID: "ev-w", Item: "work-2", Seq: 2, Kind: ledger.EventDependencyArranged, Payload: ledger.DependencyArranged{Dependency: workDepB}, At: hour(12)})
			case "task-1":
				out = append(out,
					ledger.EventRecord{ID: "ev-v1", Item: "task-1", Seq: 5, Kind: ledger.EventVerificationFailed, Payload: ledger.VerificationFailed{Grounds: "bad"}, At: hour(6)},
					ledger.EventRecord{ID: "ev-v2", Item: "task-1", Seq: 6, Kind: ledger.EventVerificationPassed, Payload: ledger.VerificationPassed{Grounds: "good"}, At: hour(7)},
					ledger.EventRecord{ID: "ev-v3", Item: "task-1", Seq: 7, Kind: ledger.EventVerificationPassed, Payload: ledger.VerificationPassed{Grounds: "gone"}, At: hour(8), Deleted: &ledger.Deletion{At: hour(9)}},
				)
			}
		}
		return out, nil
	}
	w.fake.ListItemsFunc = func(_ context.Context, _ *gorm.DB, f ledger.ItemFilter) (ledger.ItemPage, error) {
		child := func(id ids.ItemID, kind ledger.ItemKind, project ids.ProjectID, parent, task ids.ItemID, status ledger.Status) ledger.Item {
			return ledgerItem(id, kind, project, parent, task, status)
		}
		switch {
		case f.Project == "proj-a" && f.Kinds[0] == ledger.ItemWorkItem:
			return ledger.ItemPage{Items: []ledger.Item{
				child("work-1", ledger.ItemWorkItem, "proj-a", "unit-1", "task-1", ledger.StatusStarted),
				child("work-2", ledger.ItemWorkItem, "proj-a", "unit-1", "task-1", ledger.StatusRegistered),
				child("work-8", ledger.ItemWorkItem, "proj-a", "unit-8", "task-1", ledger.StatusRegistered),
			}}, nil
		case f.Project == "proj-a" && f.Kinds[0] == ledger.ItemUnit:
			return ledger.ItemPage{Items: []ledger.Item{
				child("unit-1", ledger.ItemUnit, "proj-a", "task-1", "task-1", ledger.StatusStarted),
				child("unit-4", ledger.ItemUnit, "proj-a", "task-1", "task-1", ledger.StatusCompleted),
				child("unit-5", ledger.ItemUnit, "proj-a", "task-5", "task-5", ledger.StatusCompleted),
			}}, nil
		}
		return ledger.ItemPage{}, nil
	}
	w.fake.PendingsFunc = func(_ context.Context, _ *gorm.DB, f ledger.PendingFilter) (ledger.PendingPage, error) {
		if f.Project == "proj-a" {
			return ledger.PendingPage{Pendings: []ledger.PendingRecord{pendingUnit, pendingTask, pendingProject, pendingOther}}, nil
		}
		return ledger.PendingPage{}, nil
	}

	answered := timePtr(hour(4))
	pendingUnitValue := port.PendingValue{
		ID: "pend-1", Subject: port.PendingSubject{Project: "proj-a", Item: "unit-1"}, Kind: port.PendingKindBlocker, Raiser: "run-1",
		Stops: port.PendingStopsItem, RaisedAt: hour(3), Answered: true, AnsweredAt: answered, Answer: "go",
	}
	pendingTaskValue := port.PendingValue{
		ID: "pend-2", Subject: port.PendingSubject{Project: "proj-a", Item: "task-1"}, Kind: port.PendingKindDecision,
		Stops: port.PendingStopsAction, RaisedAt: hour(3), Withdrawn: true,
	}
	planVersion := port.PlanVersion{
		Version: 1, CopyPath: "plans/1.md", Digest: "d1", NeedsWorktree: true, ChangesCode: true, Credentials: []string{"cred-a"},
		State: port.PlanVersionStateCurrent, RegisteredAt: hour(2),
	}
	portIssue := port.ReviewIssue{ID: "i1", Owner: port.IssueOwnerPlan, Text: "fix the plan"}
	portApproval := port.Approval{ID: "ap-1", Submission: "sub-b", At: hour(9)}
	w.units = []port.UnitValues{
		{
			ID: "unit-1", Project: "proj-a", Task: "task-1", Title: "title of unit-1", Priority: port.PriorityHigh, Urgent: true, Theme: true, Fix: true,
			IntroducedBy: &port.IntroducedBy{Units: []ids.ItemID{"unit-0"}}, Status: port.StatusStarted, StatusSince: hour(1),
			Issue: &port.IssueRef{Ref: "#7", URL: "https://example.test/7"}, Versions: []port.PlanVersion{planVersion}, Current: 1,
			Submissions: []port.Submission{
				{ID: "sub-a", PlanVersion: 1, RegisteredAt: hour(3)},
				{
					ID: "sub-b", PlanVersion: 1, Commits: &port.CommitRange{Base: "b1", Tip: "t1"},
					Evidence: &port.Artifact{Path: "e.md", Digest: "de"}, Report: &port.Artifact{Path: "r.md", Digest: "dr"},
					Export: &port.Artifact{Path: "x.md", Digest: "dx"}, Size: &port.ChangeSize{Files: 2, CodeAdded: 3, DocDeleted: 4},
					RegisteredAt: hour(5), Approvals: []port.Approval{portApproval},
				},
				{ID: "sub-c", PlanVersion: 1, RegisteredAt: hour(7), Deleted: true},
			},
			ValidSubmission: "sub-b", ValidApproval: &portApproval, OpenIssues: []port.ReviewIssue{portIssue}, OnTrain: true,
			Returns: []port.Return{
				{Event: "ev-1", Submission: "sub-a", At: hour(4), Kind: port.ReturnKindReview, Issues: []port.ReviewIssue{portIssue}},
				{Event: "ev-2", Submission: "sub-b", At: hour(6), Kind: port.ReturnKindReview},
				{Event: "ev-3", Submission: "sub-a", At: hour(8), Kind: port.ReturnKindReReview},
			},
			Holds: []port.Hold{
				{ID: "hold-1", Item: "unit-1", Reason: "waits", Detail: "why", Counterpart: "unit-3", Awaiting: port.HoldAwaiting{Pending: "pend-1", Change: "change"}, PlacedAt: hour(3)},
				{ID: "hold-2", Item: "unit-1", Reason: "waits", PlacedAt: hour(4), ReleasedAt: timePtr(hour(5)), ReleaseReason: "done"},
			},
			Dependencies: []port.DependencyValue{
				{
					Dependency: port.Dependency{Kind: port.ConstraintKindDependency, Waiting: "unit-1", Counterpart: "work-1", Until: port.UntilStarted, Blocks: port.BlocksPlan},
					Value:      port.ConstraintValueMet, CounterpartKind: port.ItemKindWorkItem, CounterpartProject: "proj-a", RegisteredAt: hour(3),
				},
				{
					Dependency: port.Dependency{Kind: port.ConstraintKindDependency, Waiting: "unit-1", Counterpart: "unit-3", Until: port.UntilApproved, Blocks: port.BlocksStart},
					Reason:     "needs it", Value: port.ConstraintValueNotMet, CounterpartKind: port.ItemKindUnit, CounterpartProject: "proj-c",
					RegisteredAt: hour(4), ArrangedAt: timePtr(hour(10)),
				},
			},
			Waits: []port.DependencyValue{{
				Dependency: port.Dependency{Kind: port.ConstraintKindWait, Waiting: "unit-1", Counterpart: "task-3"},
				Reason:     "waits", Value: port.ConstraintValueNeverMet, CounterpartKind: port.ItemKindTask, CounterpartProject: "proj-b", RegisteredAt: hour(5),
			}},
			WorkItemDependencies: []port.DependencyValue{
				{
					Dependency: port.Dependency{Kind: port.ConstraintKindDependency, Waiting: "work-1", Counterpart: "unit-3", Until: port.UntilStarted, Blocks: port.BlocksStart},
					Reason:     "first", Value: port.ConstraintValueNotMet, CounterpartKind: port.ItemKindUnit, CounterpartProject: "proj-c", RegisteredAt: hour(7),
				},
				{
					Dependency: port.Dependency{Kind: port.ConstraintKindDependency, Waiting: "work-1", Counterpart: "unit-3", Until: port.UntilApproved, Blocks: port.BlocksStart},
					Value:      port.ConstraintValueNotMet, CounterpartKind: port.ItemKindUnit, CounterpartProject: "proj-c", RegisteredAt: hour(8),
				},
				{
					Dependency: port.Dependency{Kind: port.ConstraintKindDependency, Waiting: "work-2", Counterpart: "unit-3", Until: port.UntilStarted, Blocks: port.BlocksStart},
					Reason:     "later", Value: port.ConstraintValueMet, CounterpartKind: port.ItemKindUnit, CounterpartProject: "proj-c", RegisteredAt: hour(6), ArrangedAt: timePtr(hour(12)),
				},
			},
			StartableAt: timePtr(hour(10)), OpenWorkItems: []ids.ItemID{"work-1", "work-2"}, Pendings: []port.PendingValue{pendingUnitValue},
		},
		{ID: "unit-2", Project: "proj-b", Task: "task-2", Title: "title of unit-2", Priority: port.PriorityNormal, Status: port.StatusRegistered, StatusSince: hour(1)},
	}
	w.tasks = []port.TaskValues{
		{
			ID: "task-1", Project: "proj-a", Title: "title of task-1", Status: port.StatusStarted, StatusSince: hour(1), Reopened: true,
			Origin: port.Origin{Requirement: "req-1"}, Scope: "scope", DoneCriteria: "done", TargetBranch: "main", Interfaces: "ifaces",
			Issue: &port.IssueRef{Ref: "#3", URL: "https://example.test/3"},
			Units: []port.ItemInfo{
				{ID: "unit-1", Kind: port.ItemKindUnit, Project: "proj-a", Parent: "task-1", Task: "task-1", Unit: "unit-1", Status: port.StatusStarted},
				{ID: "unit-4", Kind: port.ItemKindUnit, Project: "proj-a", Parent: "task-1", Task: "task-1", Unit: "unit-4", Status: port.StatusCompleted},
			},
			Versions: []port.PlanVersion{planVersion}, Current: 1, NoMoreUnits: true, Verification: ptr(true),
			Verifications: []port.Verification{
				{Event: "ev-v1", At: hour(6), Grounds: "bad"},
				{Event: "ev-v2", At: hour(7), Passed: true, Grounds: "good"},
			},
			UnitsEnded: true, Holds: []port.Hold{{ID: "hold-3", Item: "task-1", Reason: "checks", PlacedAt: hour(3)}},
			Pendings: []port.PendingValue{pendingTaskValue},
		},
		{ID: "task-2", Project: "proj-b", Title: "title of task-2", Status: port.StatusRegistered, StatusSince: hour(1), Origin: port.Origin{Report: "rep-1"}},
	}
	return w
}

func (w *valuesWorld) ledger(db *gorm.DB) port.Ledger { return NewLedger(db, w.fake) }

func (w *valuesWorld) called(method string) []ledgertest.Call {
	var out []ledgertest.Call
	for _, c := range w.fake.Calls() {
		if c.Method == method {
			out = append(out, c)
		}
	}
	return out
}

func TestUnitValuesFromBatches(t *testing.T) {
	w := newValuesWorld()
	asked := []ids.ItemID{"unit-1", "unit-2"}
	tx := &gorm.DB{}
	got, err := w.ledger(nil).Units(tenantCtx(t), tx, asked)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, w.units) {
		t.Errorf("units:\n got %+v\nwant %+v", got, w.units)
	}
	withWork := []ids.ItemID{"unit-1", "unit-2", "work-1", "work-2"}
	once := map[string][]any{
		"Items": nil, "Plans": {asked}, "StartableAt": {asked}, "Holds": {ledger.HoldFilter{Items: asked, IncludeReleased: true}},
		"Constraints": {ledger.ConstraintFilter{Waiting: withWork}}, "Events": {withWork},
	}
	for method, args := range once {
		calls := w.called(method)
		want := 1
		if method == "Items" {
			want = 2
		}
		if len(calls) != want {
			t.Errorf("%s called %d times, want %d", method, len(calls), want)
			continue
		}
		if args != nil && !reflect.DeepEqual(calls[0].Args, args) {
			t.Errorf("%s args %+v, want %+v", method, calls[0].Args, args)
		}
	}
	items := w.called("Items")
	if len(items) == 2 {
		if !reflect.DeepEqual(items[0].Args, []any{asked}) || !reflect.DeepEqual(items[1].Args, []any{[]ids.ItemID{"unit-3", "work-1", "task-3"}}) {
			t.Errorf("Items args %+v", items)
		}
	}
	if n := len(w.called("ListItems")); n != 2 {
		t.Errorf("ListItems called %d times, want once per project (2)", n)
	}
	if n := len(w.called("Pendings")); n != 2 {
		t.Errorf("Pendings called %d times, want once per project (2)", n)
	}
	for _, c := range w.fake.Calls() {
		if c.Tx != tx {
			t.Errorf("%s got tx %p, want the caller's %p", c.Method, c.Tx, tx)
		}
	}
}

func TestTaskValuesFromBatches(t *testing.T) {
	w := newValuesWorld()
	asked := []ids.ItemID{"task-1", "task-2"}
	got, err := w.ledger(nil).Tasks(tenantCtx(t), &gorm.DB{}, asked)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, w.tasks) {
		t.Errorf("tasks:\n got %+v\nwant %+v", got, w.tasks)
	}
	for _, method := range []string{"Items", "Plans", "TaskVerdicts", "Holds", "Events"} {
		calls := w.called(method)
		if len(calls) != 1 {
			t.Errorf("%s called %d times, want 1", method, len(calls))
		} else if len(calls[0].Args) == 1 {
			if a, ok := calls[0].Args[0].([]ids.ItemID); ok && !slices.Equal(a, asked) {
				t.Errorf("%s asked %v, want %v", method, a, asked)
			}
		}
	}
	if n := len(w.called("ListItems")); n != 2 {
		t.Errorf("ListItems called %d times, want once per project (2)", n)
	}
	if n := len(w.called("Pendings")); n != 2 {
		t.Errorf("Pendings called %d times, want once per project (2)", n)
	}
}

func TestValuesOrderAndUnknown(t *testing.T) {
	w := newValuesWorld()
	l := w.ledger(nil)
	units, err := l.Units(tenantCtx(t), &gorm.DB{}, []ids.ItemID{"unit-2", "unit-1", "unit-2"})
	if err != nil {
		t.Fatal(err)
	}
	if len(units) != 3 || units[0].ID != "unit-2" || units[1].ID != "unit-1" || !reflect.DeepEqual(units[0], units[2]) {
		t.Errorf("units %+v, want unit-2, unit-1, unit-2 in that order", units)
	}
	tasks, err := l.Tasks(tenantCtx(t), &gorm.DB{}, []ids.ItemID{"task-2", "task-1", "task-2"})
	if err != nil {
		t.Fatal(err)
	}
	if len(tasks) != 3 || tasks[0].ID != "task-2" || tasks[1].ID != "task-1" || !reflect.DeepEqual(tasks[0], tasks[2]) {
		t.Errorf("tasks %+v, want task-2, task-1, task-2 in that order", tasks)
	}
	if got, err := l.Units(tenantCtx(t), &gorm.DB{}, nil); err != nil || len(got) != 0 {
		t.Errorf("no ids: got %v, %v, want an empty answer", got, err)
	}

	for name, read := range map[string]func() error{
		"unit": func() error {
			_, err := l.Units(tenantCtx(t), &gorm.DB{}, []ids.ItemID{"unit-1", "unit-404"})
			return err
		},
		"task": func() error { _, err := l.Tasks(tenantCtx(t), &gorm.DB{}, []ids.ItemID{"task-404"}); return err },
	} {
		var nf *port.NotFoundError
		if err := read(); !errors.As(err, &nf) || nf.Kind != port.RecordKindItem {
			t.Errorf("unknown %s: %v, want *NotFoundError of kind item", name, err)
		}
	}
	for name, read := range map[string]func() error{
		"task as unit": func() error { _, err := l.Units(tenantCtx(t), &gorm.DB{}, []ids.ItemID{"task-1"}); return err },
		"unit as task": func() error { _, err := l.Tasks(tenantCtx(t), &gorm.DB{}, []ids.ItemID{"unit-1"}); return err },
	} {
		if err := read(); !errors.Is(err, port.ErrInvalid) {
			t.Errorf("%s: %v, want port.ErrInvalid", name, err)
		}
	}
}

func TestValuesOneReadOnlyTransaction(t *testing.T) {
	db := dbtest.Open(t).DB()
	reads := map[string]func(l port.Ledger) error{
		"Units": func(l port.Ledger) error {
			_, err := l.Units(tenantCtx(t), nil, []ids.ItemID{"unit-1", "unit-2"})
			return err
		},
		"Tasks": func(l port.Ledger) error {
			_, err := l.Tasks(tenantCtx(t), nil, []ids.ItemID{"task-1", "task-2"})
			return err
		},
	}
	for name, read := range reads {
		w := newValuesWorld()
		if err := read(w.ledger(db)); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		calls := w.fake.Calls()
		if len(calls) < 2 {
			t.Fatalf("%s: %d ledger calls", name, len(calls))
		}
		for _, c := range calls {
			if c.Tx == nil {
				t.Fatalf("%s: %s got a nil tx", name, c.Method)
			}
			if _, ok := c.Tx.Statement.ConnPool.(gorm.TxCommitter); !ok {
				t.Fatalf("%s: %s got a handle that is not a transaction", name, c.Method)
			}
			if c.Tx.Statement.ConnPool != calls[0].Tx.Statement.ConnPool {
				t.Errorf("%s: %s ran in another transaction than %s", name, c.Method, calls[0].Method)
			}
		}
	}

	failing := newValuesWorld()
	failing.fake.PlansFunc = func(context.Context, *gorm.DB, []ids.ItemID) ([]ledger.ItemPlans, error) {
		return nil, errors.New("storage failed")
	}
	if err := reads["Units"](failing.ledger(db)); err == nil {
		t.Error("a failed read gave no error")
	}
}

func TestValuesFieldsCovered(t *testing.T) {
	w := newValuesWorld()
	cover := func(name string, values any) {
		v := reflect.ValueOf(values)
		typ := v.Type().Elem()
		for f := range typ.NumField() {
			set := false
			for i := range v.Len() {
				if !v.Index(i).Field(f).IsZero() {
					set = true
				}
			}
			if !set {
				t.Errorf("%s.%s is zero in every case; map it and set it in a case", name, typ.Field(f).Name)
			}
		}
	}
	cover("UnitValues", w.units)
	cover("TaskValues", w.tasks)
	gotUnits, err := w.ledger(nil).Units(tenantCtx(t), &gorm.DB{}, []ids.ItemID{"unit-1", "unit-2"})
	if err != nil {
		t.Fatal(err)
	}
	cover("UnitValues (adapter)", gotUnits)
	gotTasks, err := w.ledger(nil).Tasks(tenantCtx(t), &gorm.DB{}, []ids.ItemID{"task-1", "task-2"})
	if err != nil {
		t.Fatal(err)
	}
	cover("TaskValues (adapter)", gotTasks)
}
