package ledgermodel

import (
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const proj ids.ProjectID = "p1"

var by = port.By{Reason: "because"}

// rig applies writes to a ledger at a clock that moves a minute per write.
type rig struct {
	t   *testing.T
	l   *Ledger
	now time.Time
}

func newRig(t *testing.T) *rig { return &rig{t: t, l: New(), now: t0} }

func (r *rig) try(w port.LedgerWrite) (port.WriteResult, []port.LedgerChange, error) {
	r.now = r.now.Add(time.Minute)
	return r.l.Apply(w, r.now)
}

func (r *rig) do(w port.LedgerWrite) (port.WriteResult, []port.LedgerChange) {
	r.t.Helper()
	res, ch, err := r.try(w)
	if err != nil {
		r.t.Fatalf("%s: %v", w.Op(), err)
	}
	return res, ch
}

func (r *rig) fails(w port.LedgerWrite, target error) {
	r.t.Helper()
	_, ch, err := r.try(w)
	if !errors.Is(err, target) || len(ch) != 0 {
		r.t.Fatalf("%s: got error %v and %d changes, want %v", w.Op(), err, len(ch), target)
	}
}

// failsMissing checks that w fails with a recoverable error that a record it
// names in role does not exist.
func (r *rig) failsMissing(w port.LedgerWrite, role port.TargetRole) {
	r.t.Helper()
	_, ch, err := r.try(w)
	var target *port.TargetNotFoundError
	if !errors.As(err, &target) || target.Role != role || !port.IsRecoverable(err) || len(ch) != 0 {
		r.t.Fatalf("%s: got error %v and %d changes, want a missing %s", w.Op(), err, len(ch), role)
	}
}

func (r *rig) task() ids.ItemID {
	res, _ := r.do(port.CreateItems{Project: proj, By: by, Tasks: []port.NewTask{{
		Ref: "t", Title: "task", Origin: port.Origin{Requirement: "r1"},
	}}})
	return res.Items["t"]
}

func (r *rig) unit(task ids.ItemID) ids.ItemID {
	res, _ := r.do(port.CreateItems{Project: proj, By: by, Units: []port.NewUnit{{
		Ref: "u", Task: port.ItemRef{ID: task}, Title: "unit", Priority: port.PriorityNormal,
	}}})
	return res.Items["u"]
}

func (r *rig) work(unit ids.ItemID) ids.ItemID {
	res, _ := r.do(port.CreateItems{Project: proj, By: by, WorkItems: []port.NewWorkItem{{
		Ref: "w", Unit: port.ItemRef{ID: unit}, Number: "1", Title: "work",
	}}})
	return res.Items["w"]
}

func (r *rig) ev(item ids.ItemID, p port.EventPayload) (port.WriteResult, []port.LedgerChange) {
	r.t.Helper()
	return r.do(port.RecordEvent{Item: item, Payload: p, By: by})
}

func (r *rig) plan(item ids.ItemID) int {
	r.t.Helper()
	res, _ := r.do(port.RegisterPlanVersion{Item: item, CopyPath: "plan.md", Digest: "d", By: by})
	return res.Version
}

func (r *rig) submit(unit ids.ItemID, version int) ids.SubmissionID {
	r.t.Helper()
	res, _ := r.do(port.RegisterSubmission{Unit: unit, PlanVersion: version, By: by})
	return res.Submission
}

func (r *rig) depend(waiting, on ids.ItemID, until port.Until, blocks port.Blocks) (port.WriteResult, []port.LedgerChange) {
	r.t.Helper()
	return r.do(port.UpdateItem{Item: waiting, By: by, AddDependencies: []port.DependencySpec{
		{On: on, Until: until, Blocks: blocks, Reason: "needs it"},
	}})
}

func (r *rig) unitValues(id ids.ItemID) port.UnitValues {
	r.t.Helper()
	v, err := r.l.unitValues(id)
	if err != nil {
		r.t.Fatal(err)
	}
	return v
}

func kinds(cs []port.LedgerChange) []port.LedgerChangeKind {
	var out []port.LedgerChangeKind
	for _, c := range cs {
		out = append(out, c.Kind)
	}
	return out
}

func wantKinds(t *testing.T, cs []port.LedgerChange, want ...port.LedgerChangeKind) {
	t.Helper()
	if got := kinds(cs); !slices.Equal(got, want) {
		t.Fatalf("change kinds = %v, want %v", got, want)
	}
}

func wantNothing(t *testing.T, res port.WriteResult, cs []port.LedgerChange) {
	t.Helper()
	if res.Applied || len(cs) != 0 || len(res.Changed) != 0 {
		t.Fatalf("applied %v with changes %v and changed %v, want no change", res.Applied, kinds(cs), res.Changed)
	}
}

func TestCreateItems(t *testing.T) {
	r := newRig(t)
	res, ch := r.do(port.CreateItems{
		Project: proj, By: by,
		Tasks: []port.NewTask{{Ref: "t", Title: "task", Origin: port.Origin{Requirement: "r1"}}},
		Units: []port.NewUnit{
			{Ref: "a", Task: port.ItemRef{Ref: "t"}, Title: "a", Priority: port.PriorityNormal},
			{Ref: "b", Task: port.ItemRef{Ref: "t"}, Title: "b", Priority: port.PriorityHigh},
		},
		WorkItems: []port.NewWorkItem{{Ref: "w", Unit: port.ItemRef{Ref: "a"}, Number: "1", Title: "w"}},
		Dependencies: []port.NewDependency{{
			Waiting: port.ItemRef{Ref: "b"}, On: port.ItemRef{Ref: "a"},
			Until: port.UntilApproved, Blocks: port.BlocksStart, Reason: "code",
		}},
	})
	if len(res.Items) != 4 || !res.Applied {
		t.Fatalf("items %v applied %v, want 4 items", res.Items, res.Applied)
	}
	wantKinds(t, ch, port.LedgerChangeEvent, port.LedgerChangeEvent, port.LedgerChangeEvent, port.LedgerChangeEvent)
	for i, c := range ch {
		if c.Number != int64(i+1) || c.Project != proj || c.Detail.EventKind != port.EventCreated {
			t.Errorf("change %d = %+v, want number %d, project %s, created event", i, c, i+1, proj)
		}
	}
	if want := slices.Sorted(func(yield func(ids.ItemID) bool) {
		for _, id := range res.Items {
			if !yield(id) {
				return
			}
		}
	}); !slices.Equal(res.Changed, want) {
		t.Errorf("changed = %v, want the four items sorted %v", res.Changed, want)
	}
	a, b := res.Items["a"], res.Items["b"]
	v := r.unitValues(b)
	if v.Status != port.StatusRegistered || v.Priority != port.PriorityHigh || len(v.Dependencies) != 1 ||
		v.Dependencies[0].Value != port.ConstraintValueNotMet || v.Dependencies[0].Dependency.Counterpart != a {
		t.Errorf("unit b = %+v, want registered, high, waiting on a", v)
	}
	if ow := r.unitValues(a).OpenWorkItems; !slices.Equal(ow, []ids.ItemID{res.Items["w"]}) {
		t.Errorf("open work items of a = %v, want the work item", ow)
	}
	tv, err := r.l.taskValues(res.Items["t"])
	if err != nil || len(tv.Units) != 2 {
		t.Errorf("task values = %+v, %v, want 2 units", tv, err)
	}
}

func TestCreateItemsRefused(t *testing.T) {
	r := newRig(t)
	task := r.task()
	u := r.unit(task)
	r.ev(task, port.Cancelled{})
	unit := func(ref port.ItemRef) port.CreateItems {
		return port.CreateItems{Project: proj, By: by, Units: []port.NewUnit{{Ref: "x", Task: ref, Title: "x", Priority: port.PriorityNormal}}}
	}
	r.fails(unit(port.ItemRef{ID: task}), port.ErrForm)
	r.fails(unit(port.ItemRef{ID: "missing"}), port.ErrNotFound)
	r.fails(unit(port.ItemRef{}), port.ErrForm)
	r.fails(unit(port.ItemRef{ID: u}), port.ErrForm)
	r.fails(port.CreateItems{Project: proj, By: by, Tasks: []port.NewTask{{Ref: "t", Title: "x"}}}, port.ErrForm)
	r.fails(port.CreateItems{Project: proj, By: by, Tasks: []port.NewTask{
		{Ref: "t", Title: "x", Origin: port.Origin{Requirement: "r"}}, {Ref: "t", Title: "y", Origin: port.Origin{Requirement: "r"}},
	}}, port.ErrForm)
	live := r.task()
	bad := port.CreateItems{Project: proj, By: by, Dependencies: []port.NewDependency{{
		Waiting: port.ItemRef{ID: live}, On: port.ItemRef{ID: u}, Until: port.UntilApproved, Blocks: port.BlocksStart, Reason: "x",
	}}}
	r.fails(bad, port.ErrForm)
}

func TestCreateItemsDependencyOfExistingItem(t *testing.T) {
	r := newRig(t)
	task := r.task()
	v := r.unit(task)
	res, ch := r.do(port.CreateItems{
		Project: proj, By: by,
		Units: []port.NewUnit{{Ref: "a", Task: port.ItemRef{ID: task}, Title: "a", Priority: port.PriorityNormal}},
		Dependencies: []port.NewDependency{
			{Waiting: port.ItemRef{ID: v}, On: port.ItemRef{Ref: "a"}, Until: port.UntilApproved, Blocks: port.BlocksStart, Reason: "code"},
			{Waiting: port.ItemRef{ID: v}, On: port.ItemRef{Ref: "a"}, Until: port.UntilLanded, Blocks: port.BlocksBoard, Reason: "merge"},
		},
	})
	if want := slices.Sorted(slices.Values([]ids.ItemID{res.Items["a"], v})); !slices.Equal(res.Changed, want) {
		t.Errorf("changed = %v, want %v", res.Changed, want)
	}
	wantKinds(t, ch, port.LedgerChangeEvent, port.LedgerChangeItemUpdated)
	if c := ch[1]; c.Item != v || c.Project != proj || !slices.Equal(c.Detail.Fields, []string{"dependencies"}) {
		t.Errorf("change = %+v, want the dependencies of %s updated", c, v)
	}
}

func TestRecordEvent(t *testing.T) {
	r := newRig(t)
	task := r.task()
	u := r.unit(task)
	res, ch := r.ev(u, port.Started{})
	wantKinds(t, ch, port.LedgerChangeEvent)
	if res.Event == "" || ch[0].Item != u || ch[0].Detail.EventKind != port.EventStarted ||
		!reflect.DeepEqual(ch[0].Records, []port.RecordRef{{Kind: port.RecordKindEvent, ID: string(res.Event)}}) ||
		!slices.Equal(res.Changed, []ids.ItemID{u}) || !ch[0].At.Equal(r.now) {
		t.Fatalf("result %+v change %+v, want the started event of %s at %v", res, ch, u, r.now)
	}
	if v := r.unitValues(u); v.Status != port.StatusStarted {
		t.Errorf("status = %s, want started", v.Status)
	}

	sub := r.submit(u, r.plan(u))
	res, _ = r.ev(u, port.Approved{Submission: sub})
	if v := r.unitValues(u); res.Approval == "" || v.ValidApproval == nil || v.ValidApproval.ID != res.Approval {
		t.Errorf("approval = %v, valid %+v, want the assigned one valid", res.Approval, v.ValidApproval)
	}

	r.fails(port.RecordEvent{Item: u, Payload: port.Reopened{}, By: by}, port.ErrForm)
	r.fails(port.RecordEvent{Item: u, By: by}, port.ErrForm)
	r.fails(port.RecordEvent{Item: "missing", Payload: port.Started{}, By: by}, port.ErrNotFound)
	r.fails(port.RecordEvent{Item: u, Payload: port.Approved{Submission: "missing"}, By: by}, port.ErrNotFound)
	r.fails(port.RecordEvent{Item: u, Payload: port.PlanActivated{Version: 9}, By: by}, port.ErrNotFound)
	second := r.submit(u, 1)
	r.fails(port.RecordEvent{Item: u, Payload: port.Approved{Submission: sub}, By: by}, port.ErrForm)
	r.fails(port.RecordEvent{Item: u, Payload: port.Returned{
		Submission: sub, ReturnKind: port.ReturnKindReview,
		Issues: []port.ReviewIssue{{ID: "i"}},
	}, By: by}, port.ErrForm)
	r.fails(port.RecordEvent{Item: u, Payload: port.Returned{Submission: second, ReturnKind: port.ReturnKindReview}, By: by}, port.ErrForm)
	r.failsMissing(port.RecordEvent{Item: u, Payload: port.Started{}, By: port.By{Cause: port.Cause{Kind: port.CauseKindEvent, Event: "missing"}}},
		port.TargetRoleCause)

	r.ev(u, port.Cancelled{})
	r.fails(port.RecordEvent{Item: u, Payload: port.Started{}, By: by}, port.ErrEnded)
	r.ev(u, port.IssueLinked{Issue: port.IssueRef{Ref: "#1"}})
	if v := r.unitValues(u); v.Issue == nil || v.Issue.Ref != "#1" {
		t.Errorf("issue = %+v, want #1", v.Issue)
	}
}

func TestPlanAndSubmission(t *testing.T) {
	r := newRig(t)
	u := r.unit(r.task())
	res, ch := r.do(port.RegisterPlanVersion{Item: u, CopyPath: "p.md", Digest: "d1", By: by})
	wantKinds(t, ch, port.LedgerChangeEvent)
	if res.Version != 1 || res.Event == "" || ch[0].Detail.EventKind != port.EventPlanRegistered {
		t.Fatalf("version %d event %q change %+v, want version 1 and a plan-registered event", res.Version, res.Event, ch)
	}
	if v := r.plan(u); v != 2 {
		t.Fatalf("second version = %d, want 2", v)
	}
	r.fails(port.RegisterPlanVersion{Item: u, CopyPath: "p.md", By: by}, port.ErrForm)

	r.ev(u, port.PlanActivated{Version: 2})
	if v := r.unitValues(u); v.Current != 2 || len(v.Versions) != 2 {
		t.Errorf("current = %d with %d versions, want version 2 of 2", v.Current, len(v.Versions))
	}
	r.ev(u, port.PlanInvalidated{Version: 1, Invalidation: port.PlanInvalidationWithdrawn})
	r.fails(port.RecordEvent{Item: u, Payload: port.PlanActivated{Version: 1}, By: by}, port.ErrForm)

	res, ch = r.do(port.RegisterSubmission{Unit: u, PlanVersion: 2, By: by})
	wantKinds(t, ch, port.LedgerChangeEvent)
	if v := r.unitValues(u); res.Submission == "" || res.Event == "" || v.ValidSubmission != res.Submission || len(v.Submissions) != 1 {
		t.Errorf("submission %q valid %q, want the new one valid", res.Submission, v.ValidSubmission)
	}
	r.fails(port.RegisterSubmission{Unit: u, PlanVersion: 9, By: by}, port.ErrNotFound)
	r.fails(port.RegisterSubmission{Unit: u, PlanVersion: 2, Commits: &port.CommitRange{Base: "a", Tip: "b"}, By: by}, port.ErrForm)
	r.fails(port.RegisterSubmission{Unit: u, PlanVersion: 2, Size: &port.ChangeSize{Files: 1}, By: by}, port.ErrForm)
	r.fails(port.RegisterSubmission{Unit: u, PlanVersion: 2, Evidence: &port.Artifact{Path: "e"}, By: by}, port.ErrForm)

	res2, ch := r.do(port.RepointSubmission{Submission: res.Submission, PlanVersion: 1, By: by})
	wantKinds(t, ch, port.LedgerChangeSubmissionUpdated)
	if d := ch[0].Detail; d.PlanVersionBefore != 2 || d.PlanVersionAfter != 1 || d.Reason != by.Reason ||
		ch[0].Item != u || !slices.Equal(res2.Changed, []ids.ItemID{u}) {
		t.Errorf("change %+v changed %v, want 2 to 1 on %s", ch[0], res2.Changed, u)
	}
	res2, ch = r.do(port.RepointSubmission{Submission: res.Submission, PlanVersion: 1, By: by})
	wantNothing(t, res2, ch)
	r.fails(port.RepointSubmission{Submission: "missing", PlanVersion: 1, By: by}, port.ErrNotFound)
	r.fails(port.RepointSubmission{Submission: res.Submission, PlanVersion: 9, By: by}, port.ErrNotFound)
}

func TestRecordSize(t *testing.T) {
	r := newRig(t)
	u := r.unit(r.task())
	started, _ := r.ev(u, port.Started{})
	landed, _ := r.ev(u, port.Landed{Base: "a", Tip: "b"})
	size := port.ChangeSize{Files: 2, CodeAdded: 5}
	res, ch := r.do(port.RecordSize{Event: landed.Event, Size: size, By: by})
	wantKinds(t, ch, port.LedgerChangeEventSized)
	if ch[0].Item != u || !slices.Equal(res.Changed, []ids.ItemID{u}) {
		t.Errorf("change %+v changed %v, want %s", ch[0], res.Changed, u)
	}
	res, ch = r.do(port.RecordSize{Event: landed.Event, Size: size, By: by})
	wantNothing(t, res, ch)
	r.fails(port.RecordSize{Event: landed.Event, Size: port.ChangeSize{Files: 3}, By: by}, port.ErrForm)
	r.fails(port.RecordSize{Event: started.Event, Size: size, By: by}, port.ErrForm)
	r.fails(port.RecordSize{Event: "missing", Size: size, By: by}, port.ErrNotFound)
	r.fails(port.RecordSize{Event: landed.Event, Size: port.ChangeSize{Files: -1}, By: by}, port.ErrForm)
}

func TestConstraintChanges(t *testing.T) {
	r := newRig(t)
	task := r.task()
	u, v := r.unit(task), r.unit(task)
	d := port.Dependency{Kind: port.ConstraintKindDependency, Waiting: v, Counterpart: u, Until: port.UntilApproved, Blocks: port.BlocksStart}
	res, ch := r.depend(v, u, port.UntilApproved, port.BlocksStart)
	wantKinds(t, ch, port.LedgerChangeItemUpdated)
	if !slices.Equal(ch[0].Detail.Fields, []string{"dependencies"}) || !slices.Equal(res.Changed, []ids.ItemID{v}) {
		t.Errorf("change %+v changed %v, want dependencies of %s", ch[0], res.Changed, v)
	}

	sub := r.submit(u, r.plan(u))
	res, ch = r.ev(u, port.Approved{Submission: sub})
	wantKinds(t, ch, port.LedgerChangeEvent, port.LedgerChangeConstraintMet)
	cause := &port.EventRef{Item: u, Event: res.Event}
	if c := ch[1]; c.Item != v || c.Project != proj || !reflect.DeepEqual(c.Detail.Constraint, &d) || !reflect.DeepEqual(c.Detail.CausedBy, cause) {
		t.Errorf("constraint change = %+v, want %s met by %+v", c, v, cause)
	}
	if !slices.Equal(res.Changed, []ids.ItemID{u}) {
		t.Errorf("changed = %v, want only %s: the waiter's record did not change", res.Changed, u)
	}

	res2, ch := r.do(port.DeleteEvent{Event: res.Event, By: by})
	wantKinds(t, ch, port.LedgerChangeEventDeleted, port.LedgerChangeConstraintUnmet)
	if ch[0].Detail.EventKind != port.EventApproved || !reflect.DeepEqual(ch[1].Detail.CausedBy, cause) || !slices.Equal(res2.Changed, []ids.ItemID{u}) {
		t.Errorf("changes %+v, want the approved event deleted with v unmet", ch)
	}

	res, ch = r.ev(u, port.Cancelled{})
	wantKinds(t, ch, port.LedgerChangeEvent, port.LedgerChangeConstraintNeverMet)
	if ch[1].Item != v || ch[1].Detail.CausedBy == nil || ch[1].Detail.CausedBy.Event != res.Event {
		t.Errorf("never-met change = %+v, want %s caused by the cancellation", ch[1], v)
	}

	x := r.unit(task)
	res, ch = r.depend(x, u, port.UntilApproved, port.BlocksStart)
	wantKinds(t, ch, port.LedgerChangeItemUpdated, port.LedgerChangeConstraintNeverMet)
	if ch[1].Item != x || ch[1].Detail.CausedBy != nil {
		t.Errorf("never-met change = %+v, want %s without a cause: the dependency was added", ch[1], x)
	}

	y := r.unit(task)
	r.depend(y, x, port.UntilStarted, port.BlocksPlan)
	r.ev(y, port.Cancelled{})
	_, ch = r.ev(x, port.Started{})
	wantKinds(t, ch, port.LedgerChangeEvent)
}

func TestUnitsEnded(t *testing.T) {
	r := newRig(t)
	task := r.task()
	a, b := r.unit(task), r.unit(task)
	_, ch := r.ev(a, port.Completed{})
	wantKinds(t, ch, port.LedgerChangeEvent)
	_, ch = r.ev(b, port.Cancelled{})
	wantKinds(t, ch, port.LedgerChangeEvent, port.LedgerChangeUnitsEnded)
	if ch[1].Item != task || ch[1].Project != proj {
		t.Errorf("units-ended change = %+v, want the task", ch[1])
	}
	c := r.unit(task)
	_, ch = r.ev(c, port.Completed{})
	wantKinds(t, ch, port.LedgerChangeEvent, port.LedgerChangeUnitsEnded)
	if tv, err := r.l.taskValues(task); err != nil || !tv.UnitsEnded {
		t.Errorf("task values = %+v, %v, want units ended", tv, err)
	}
}

func TestUnitsEndedNotOnTaskReopening(t *testing.T) {
	ended := func(t *testing.T) (*rig, ids.ItemID, ids.EventID) {
		r := newRig(t)
		task := r.task()
		r.ev(r.unit(task), port.Completed{})
		res, _ := r.ev(task, port.Completed{})
		return r, task, res.Event
	}
	t.Run("reopened", func(t *testing.T) {
		r, task, _ := ended(t)
		_, ch := r.ev(task, port.Reopened{})
		wantKinds(t, ch, port.LedgerChangeEvent)
	})
	t.Run("completed deleted", func(t *testing.T) {
		r, _, completed := ended(t)
		_, ch := r.do(port.DeleteEvent{Event: completed, By: by})
		wantKinds(t, ch, port.LedgerChangeEventDeleted)
	})
}

func TestUpdateItem(t *testing.T) {
	r := newRig(t)
	task := r.task()
	u, v := r.unit(task), r.unit(task)
	res, ch := r.do(port.UpdateItem{Item: u, Title: ptr("new"), Urgent: ptr(true), By: by})
	wantKinds(t, ch, port.LedgerChangeItemUpdated)
	if got := r.unitValues(u); got.Title != "new" || !got.Urgent || !slices.Equal(ch[0].Detail.Fields, []string{"title", "urgent"}) ||
		!slices.Equal(res.Changed, []ids.ItemID{u}) {
		t.Errorf("title %q urgent %v fields %v, want the update", got.Title, got.Urgent, ch[0].Detail.Fields)
	}
	res, ch = r.do(port.UpdateItem{Item: u, Title: ptr("new"), By: by})
	wantNothing(t, res, ch)
	r.fails(port.UpdateItem{Item: task, Priority: ptr(port.PriorityHigh), By: by}, port.ErrForm)
	r.fails(port.UpdateItem{Item: u, Scope: ptr("s"), By: by}, port.ErrForm)
	r.fails(port.UpdateItem{Item: "missing", Title: ptr("x"), By: by}, port.ErrNotFound)
	r.failsMissing(port.UpdateItem{Item: u, IntroducedBy: &port.IntroducedBy{Units: []ids.ItemID{"missing"}}, By: by}, port.TargetRoleIntroducedBy)

	r.depend(u, v, port.UntilLanded, port.BlocksBoard)
	if got := r.unitValues(u); len(got.Dependencies) != 1 || got.Dependencies[0].Reason != "needs it" {
		t.Fatalf("dependencies = %+v, want one", got.Dependencies)
	}
	res, ch = r.depend(u, v, port.UntilLanded, port.BlocksBoard)
	wantNothing(t, res, ch)
	_, ch = r.do(port.UpdateItem{Item: u, By: by, AddDependencies: []port.DependencySpec{{On: v, Until: port.UntilLanded, Blocks: port.BlocksBoard, Reason: "other"}}})
	wantKinds(t, ch, port.LedgerChangeItemUpdated)
	spec := port.DependencySpec{On: v, Until: port.UntilLanded, Blocks: port.BlocksBoard, Reason: "gone"}
	_, ch = r.do(port.UpdateItem{Item: u, By: by, RemoveDependencies: []port.DependencySpec{spec}, AddDependencies: []port.DependencySpec{{On: v, Until: port.UntilLanded, Blocks: port.BlocksBoard, Reason: "other"}}})
	wantKinds(t, ch)
	r.fails(port.UpdateItem{Item: u, By: by, RemoveDependencies: []port.DependencySpec{{On: v, Until: port.UntilLanded, Blocks: port.BlocksBoard}}, AddDependencies: []port.DependencySpec{{On: v, Until: port.UntilStarted, Blocks: port.BlocksStart}}}, port.ErrForm)
	res, ch = r.do(port.UpdateItem{Item: u, By: by, RemoveDependencies: []port.DependencySpec{spec}})
	wantKinds(t, ch, port.LedgerChangeItemUpdated)
	if got := r.unitValues(u); len(got.Dependencies) != 0 {
		t.Errorf("dependencies = %+v, want none", got.Dependencies)
	}
	res, ch = r.do(port.UpdateItem{Item: u, By: by, RemoveDependencies: []port.DependencySpec{spec}})
	wantNothing(t, res, ch)
	spec.Until = port.UntilStarted
	r.fails(port.UpdateItem{Item: u, By: by, RemoveDependencies: []port.DependencySpec{spec}}, port.ErrNotFound)

	r.fails(port.UpdateItem{Item: u, By: by, AddDependencies: []port.DependencySpec{{On: v, Until: port.UntilStarted, Blocks: port.BlocksStart}}}, port.ErrForm)
	r.failsMissing(port.UpdateItem{Item: u, By: by, AddDependencies: []port.DependencySpec{{On: "missing", Until: port.UntilStarted, Blocks: port.BlocksStart, Reason: "x"}}}, port.TargetRoleCounterpart)
	r.fails(port.UpdateItem{Item: task, By: by, AddDependencies: []port.DependencySpec{{On: u, Until: port.UntilStarted, Blocks: port.BlocksStart, Reason: "x"}}}, port.ErrForm)
	r.fails(port.UpdateItem{Item: u, By: by, AddDependencies: []port.DependencySpec{{On: task, Until: port.UntilStarted, Blocks: port.BlocksStart, Reason: "x"}}}, port.ErrForm)

	r.depend(u, v, port.UntilApproved, port.BlocksStart)
	_, _, err := r.try(port.UpdateItem{Item: v, By: by, AddDependencies: []port.DependencySpec{{On: u, Until: port.UntilSubmitted, Blocks: port.BlocksPlan, Reason: "x"}}})
	var cycle *port.CycleError
	if !errors.As(err, &cycle) || !slices.Contains(cycle.Items, u) || !slices.Contains(cycle.Items, v) {
		t.Errorf("err = %v, want a cycle through %s and %s", err, u, v)
	}
	r.ev(v, port.Cancelled{})
	_, ch = r.do(port.UpdateItem{Item: v, Title: ptr("x"), By: by})
	wantKinds(t, ch, port.LedgerChangeItemUpdated)
}

func TestUpdateItemOnEndedItem(t *testing.T) {
	t.Run("landed fix unit", func(t *testing.T) {
		r := newRig(t)
		task := r.task()
		cause := r.unit(task)
		res, _ := r.do(port.CreateItems{Project: proj, By: by, Units: []port.NewUnit{{
			Ref: "f", Task: port.ItemRef{ID: task}, Title: "fix", Priority: port.PriorityNormal, Fix: true,
		}}})
		fix := res.Items["f"]
		r.ev(fix, port.Landed{Base: "a", Tip: "b"})
		res, ch := r.do(port.UpdateItem{Item: fix, IntroducedBy: &port.IntroducedBy{Units: []ids.ItemID{cause}}, By: by})
		wantKinds(t, ch, port.LedgerChangeItemUpdated)
		if !slices.Equal(ch[0].Detail.Fields, []string{"introduced-by"}) || !slices.Equal(res.Changed, []ids.ItemID{fix}) {
			t.Errorf("fields %v changed %v, want introduced-by of %s", ch[0].Detail.Fields, res.Changed, fix)
		}
	})
	t.Run("completed task", func(t *testing.T) {
		r := newRig(t)
		task := r.task()
		r.ev(task, port.Completed{})
		_, ch := r.do(port.UpdateItem{Item: task, Scope: ptr("narrower"), By: by})
		wantKinds(t, ch, port.LedgerChangeItemUpdated)
	})
}

func TestWaits(t *testing.T) {
	r := newRig(t)
	task := r.task()
	a, b := r.unit(task), r.unit(task)
	res, ch := r.do(port.StartWait{Unit: a, On: b, By: by})
	wantKinds(t, ch, port.LedgerChangeWaitStarted)
	if ch[0].Item != a || ch[0].Detail.Counterpart != b || !slices.Equal(res.Changed, []ids.ItemID{a}) {
		t.Errorf("change %+v, want a wait of %s on %s", ch[0], a, b)
	}
	if v := r.unitValues(a); len(v.Waits) != 1 || v.Waits[0].Value != port.ConstraintValueNotMet || v.StartableAt != nil {
		t.Errorf("waits = %+v startable %v, want one not met", v.Waits, v.StartableAt)
	}
	res, ch = r.do(port.StartWait{Unit: a, On: b, By: by})
	wantNothing(t, res, ch)
	_, ch = r.do(port.StartWait{Unit: a, On: b, By: port.By{Reason: "again"}})
	wantKinds(t, ch, port.LedgerChangeWaitStarted)
	if v := r.unitValues(a); v.Waits[0].Reason != "again" {
		t.Errorf("reason = %q, want again", v.Waits[0].Reason)
	}

	_, _, err := r.try(port.StartWait{Unit: b, On: a, By: by})
	var cycle *port.CycleError
	if !errors.As(err, &cycle) {
		t.Errorf("err = %v, want a cycle", err)
	}
	r.fails(port.StartWait{Unit: a, On: a, By: by}, port.ErrForm)
	r.fails(port.StartWait{Unit: a, On: task, By: by}, port.ErrForm)
	r.failsMissing(port.StartWait{Unit: a, On: "missing", By: by}, port.TargetRoleCounterpart)
	r.fails(port.StartWait{Unit: a, On: b}, port.ErrForm)

	_, ch = r.do(port.CancelWait{Unit: a, On: b, By: by})
	wantKinds(t, ch, port.LedgerChangeWaitCancelled)
	res, ch = r.do(port.CancelWait{Unit: a, On: b, By: by})
	wantNothing(t, res, ch)
	r.fails(port.CancelWait{Unit: b, On: a, By: by}, port.ErrNotFound)

	r.ev(b, port.Cancelled{})
	_, ch = r.do(port.StartWait{Unit: a, On: b, By: by})
	wantKinds(t, ch, port.LedgerChangeWaitStarted, port.LedgerChangeConstraintNeverMet)
	r.ev(a, port.Cancelled{})
	r.fails(port.StartWait{Unit: a, On: b, By: by}, port.ErrEnded)
	_, ch = r.do(port.CancelWait{Unit: a, On: b, By: by})
	wantKinds(t, ch, port.LedgerChangeWaitCancelled)
}

func TestCycleThroughWorkItemStart(t *testing.T) {
	r := newRig(t)
	task := r.task()
	u, x := r.unit(task), r.unit(task)
	w := r.work(u)
	r.depend(x, w, port.UntilCompleted, port.BlocksStart)
	_, ch, err := r.try(port.UpdateItem{Item: u, By: by, AddDependencies: []port.DependencySpec{
		{On: x, Until: port.UntilApproved, Blocks: port.BlocksStart, Reason: "needs it"},
	}})
	var cycle *port.CycleError
	if !errors.As(err, &cycle) || len(ch) != 0 || !slices.Equal(cycle.Items, []ids.ItemID{u, x, w}) {
		t.Errorf("err = %v with %d changes, want the cycle %s, %s, %s", err, len(ch), u, x, w)
	}
}

// TestCycleCheckOnlyOnAddedConstraint checks that a write adding no
// constraint goes through although its item is on a cycle: a and b depend
// on each other since the cancellation of b, under which b's dependency was
// added, was deleted.
func TestCycleCheckOnlyOnAddedConstraint(t *testing.T) {
	onCycle := func(t *testing.T) (*rig, ids.ItemID, ids.ItemID, ids.ItemID) {
		r := newRig(t)
		task := r.task()
		a, b, c := r.unit(task), r.unit(task), r.unit(task)
		r.do(port.StartWait{Unit: a, On: c, By: by})
		r.depend(a, b, port.UntilApproved, port.BlocksStart)
		cancelled, _ := r.ev(b, port.Cancelled{})
		r.do(port.CreateItems{Project: proj, By: by, Dependencies: []port.NewDependency{{
			Waiting: port.ItemRef{ID: b}, On: port.ItemRef{ID: a}, Until: port.UntilApproved, Blocks: port.BlocksStart, Reason: "needs it",
		}}})
		r.do(port.DeleteEvent{Event: cancelled.Event, By: by})
		if g := r.l.graph(); !slices.Contains(g[a], b) || !slices.Contains(g[b], a) {
			t.Fatalf("graph = %v, want %s and %s waiting for each other", g, a, b)
		}
		return r, a, b, c
	}
	t.Run("title", func(t *testing.T) {
		r, a, _, _ := onCycle(t)
		_, ch := r.do(port.UpdateItem{Item: a, Title: ptr("renamed"), By: by})
		wantKinds(t, ch, port.LedgerChangeItemUpdated)
	})
	t.Run("dependency reason", func(t *testing.T) {
		r, a, b, _ := onCycle(t)
		_, ch := r.do(port.UpdateItem{Item: a, By: by, AddDependencies: []port.DependencySpec{
			{On: b, Until: port.UntilApproved, Blocks: port.BlocksStart, Reason: "other"},
		}})
		wantKinds(t, ch, port.LedgerChangeItemUpdated)
	})
	t.Run("wait reason", func(t *testing.T) {
		r, a, _, c := onCycle(t)
		_, ch := r.do(port.StartWait{Unit: a, On: c, By: port.By{Reason: "again"}})
		wantKinds(t, ch, port.LedgerChangeWaitStarted)
	})
}

func TestHolds(t *testing.T) {
	r := newRig(t)
	task := r.task()
	u, v := r.unit(task), r.unit(task)
	res, ch := r.do(port.PlaceHold{Item: u, Reason: "why", Counterpart: v, By: by})
	wantKinds(t, ch, port.LedgerChangeHoldPlaced)
	if res.Hold == "" || ch[0].Item != u || ch[0].Detail.HoldReason != "why" || !slices.Equal(res.Changed, []ids.ItemID{u}) {
		t.Fatalf("hold %q change %+v, want a hold on %s", res.Hold, ch[0], u)
	}
	if h := r.unitValues(u).Holds; len(h) != 1 || h[0].ID != res.Hold || h[0].Counterpart != v || !h[0].PlacedAt.Equal(r.now) {
		t.Errorf("holds = %+v, want the placed one", h)
	}
	hold := res.Hold

	_, ch = r.do(port.UpdateHold{Hold: hold, Awaiting: port.HoldAwaiting{Change: "c"}, By: by})
	wantKinds(t, ch, port.LedgerChangeHoldUpdated)
	res, ch = r.do(port.UpdateHold{Hold: hold, Awaiting: port.HoldAwaiting{Change: "c"}, By: by})
	wantNothing(t, res, ch)
	r.fails(port.UpdateHold{Hold: hold, Awaiting: port.HoldAwaiting{Change: "c", Pending: "p"}, By: by}, port.ErrForm)
	r.fails(port.UpdateHold{Hold: hold, Awaiting: port.HoldAwaiting{Pending: "missing"}, By: by}, port.ErrNotFound)
	r.fails(port.UpdateHold{Hold: "missing", By: by}, port.ErrNotFound)

	_, ch = r.ev(v, port.Completed{})
	wantKinds(t, ch, port.LedgerChangeEvent, port.LedgerChangeHoldItemEnded)
	if c := ch[1]; c.Item != u || c.Detail.Hold != hold || c.Detail.CounterpartStatus != port.StatusCompleted {
		t.Errorf("hold-item-ended change = %+v, want %s ended completed", c, hold)
	}

	_, ch = r.do(port.ReleaseHold{Hold: hold, By: by})
	wantKinds(t, ch, port.LedgerChangeHoldReleased)
	if h := r.unitValues(u).Holds; h[0].ReleasedAt == nil || !h[0].ReleasedAt.Equal(r.now) || h[0].ReleaseReason != by.Reason {
		t.Errorf("hold = %+v, want released now", h[0])
	}
	res, ch = r.do(port.ReleaseHold{Hold: hold, By: by})
	wantNothing(t, res, ch)
	r.fails(port.UpdateHold{Hold: hold, By: by}, port.ErrForm)
	r.fails(port.ReleaseHold{Hold: "missing", By: by}, port.ErrNotFound)
	r.fails(port.PlaceHold{Item: r.work(u), Reason: "x", By: by}, port.ErrForm)
	r.fails(port.PlaceHold{Item: u, By: by}, port.ErrForm)
	r.failsMissing(port.PlaceHold{Item: u, Reason: "x", Counterpart: "missing", By: by}, port.TargetRoleCounterpart)
	r.ev(u, port.Cancelled{})
	r.fails(port.PlaceHold{Item: u, Reason: "x", By: by}, port.ErrEnded)
}

func TestDecisions(t *testing.T) {
	r := newRig(t)
	u := r.unit(r.task())
	sub := r.submit(u, r.plan(u))
	r.ev(u, port.Returned{
		Submission: sub, ReturnKind: port.ReturnKindReview,
		Issues: []port.ReviewIssue{{ID: "i1", Owner: port.IssueOwnerImplementation}, {ID: "i2", Owner: port.IssueOwnerPlan}},
	})
	res, ch := r.do(port.RecordDecision{
		Project: proj, Item: u, Source: port.DecisionSourceUser, Question: "q", Choice: "c",
		RejectedIssues: []string{"i1"}, By: by,
	})
	wantKinds(t, ch, port.LedgerChangeDecisionRecorded)
	if res.Decision == "" || ch[0].Item != u || ch[0].Detail.Source != port.DecisionSourceUser || !slices.Equal(res.Changed, []ids.ItemID{u}) {
		t.Errorf("decision %q change %+v, want a user decision on %s", res.Decision, ch[0], u)
	}
	if got := r.unitValues(u).OpenIssues; len(got) != 1 || got[0].ID != "i2" {
		t.Errorf("open issues = %+v, want i2 only", got)
	}

	_, ch = r.do(port.RecordDecision{Project: proj, Source: port.DecisionSourceUser, Question: "q", Choice: "c", By: by})
	if ch[0].Item != "" || ch[0].Project != proj {
		t.Errorf("project decision change = %+v, want the project only", ch[0])
	}
	session := port.RecordDecision{Project: proj, Item: u, Source: port.DecisionSourceSession, Question: "q", Choice: "c", By: by}
	r.fails(session, port.ErrForm)
	session.Options, session.Rationale, session.Undo = []string{"a"}, "why", "cannot"
	session.Basis = &port.Basis{Pending: "missing"}
	_, _, err := r.try(session)
	var target *port.TargetNotFoundError
	if !errors.As(err, &target) || target.Role != port.TargetRoleBasis {
		t.Errorf("err = %v, want a missing basis", err)
	}
	session.Basis = nil
	r.do(session)
	r.fails(port.RecordDecision{Project: proj, Item: "missing", Source: port.DecisionSourceUser, Question: "q", Choice: "c", By: by}, port.ErrNotFound)
	r.fails(port.RecordDecision{Project: "other", Item: u, Source: port.DecisionSourceUser, Question: "q", Choice: "c", By: by}, port.ErrForm)
	r.ev(u, port.Cancelled{})
	r.do(port.RecordDecision{Project: proj, Item: u, Source: port.DecisionSourceUser, Question: "q", Choice: "c", By: by})

	got := r.l.Decisions([]ids.ItemID{u, "missing"})
	if len(got) != 3 || got[0].ID != res.Decision || !slices.Equal(got[0].RejectedIssues, []string{"i1"}) ||
		got[1].Source != port.DecisionSourceSession || !slices.Equal(got[1].Options, []string{"a"}) || !got[2].At.IsZero() {
		t.Errorf("decisions about %s = %+v, want its three in the order recorded, without a time", u, got)
	}
	if got := r.l.Decisions(nil); len(got) != 0 {
		t.Errorf("decisions about no item = %+v, want none", got)
	}
}

func TestPendings(t *testing.T) {
	r := newRig(t)
	u := r.unit(r.task())
	raise := port.RaisePending{
		Subject: port.PendingSubject{Project: proj, Item: u}, Kind: port.PendingKindDecision,
		Stops: port.PendingStopsItem, Question: "q", Background: "b", Options: []string{"yes", "no"}, By: by,
	}
	res, ch := r.do(raise)
	wantKinds(t, ch, port.LedgerChangePendingRaised)
	p := res.Pending
	if p == "" || ch[0].Item != u || !slices.Equal(res.Changed, []ids.ItemID{u}) {
		t.Fatalf("pending %q change %+v, want one on %s", p, ch[0], u)
	}
	if got := r.unitValues(u).Pendings; len(got) != 1 || got[0].ID != p || got[0].Answered || !got[0].RaisedAt.Equal(r.now) {
		t.Errorf("pendings = %+v, want the raised one", got)
	}
	_, ch = r.do(port.NotePending{Pending: p, Text: "again", By: by})
	wantKinds(t, ch, port.LedgerChangePendingNoted)

	_, ch = r.do(port.AnswerPending{Pending: p, Text: "yes", By: by})
	wantKinds(t, ch, port.LedgerChangePendingAnswered)
	if got := r.unitValues(u).Pendings[0]; !got.Answered || got.Answer != "yes" || got.AnsweredAt == nil || !got.AnsweredAt.Equal(r.now) {
		t.Errorf("pending = %+v, want answered yes", got)
	}
	res, ch = r.do(port.AnswerPending{Pending: p, Text: "yes", By: by})
	wantNothing(t, res, ch)
	_, _, err := r.try(port.AnswerPending{Pending: p, Text: "no", By: by})
	var answered *port.AnsweredError
	if !errors.As(err, &answered) || answered.Existing != "yes" {
		t.Errorf("err = %v, want the existing answer yes", err)
	}

	second, _ := r.do(raise)
	_, ch = r.do(port.WithdrawPending{Pending: second.Pending, By: by})
	wantKinds(t, ch, port.LedgerChangePendingWithdrawn)
	if got := r.unitValues(u).Pendings[1]; !got.Withdrawn {
		t.Errorf("pending = %+v, want withdrawn", got)
	}
	res, ch = r.do(port.WithdrawPending{Pending: second.Pending, By: by})
	wantNothing(t, res, ch)
	_, ch = r.do(port.AnswerPending{Pending: second.Pending, Text: "late", By: by})
	wantKinds(t, ch, port.LedgerChangePendingAnswered)
	if got := r.unitValues(u).Pendings[1]; !got.Withdrawn || !got.Answered || got.Answer != "late" || got.AnsweredAt == nil || !got.AnsweredAt.Equal(r.now) {
		t.Errorf("pending = %+v, want withdrawn and answered late", got)
	}
	res, ch = r.do(port.AnswerPending{Pending: second.Pending, Text: "late", By: by})
	wantNothing(t, res, ch)
	_, _, err = r.try(port.AnswerPending{Pending: second.Pending, Text: "other", By: by})
	if !errors.As(err, &answered) || answered.Existing != "late" {
		t.Errorf("err = %v, want the existing answer late", err)
	}
	r.fails(port.NotePending{Pending: "missing", Text: "x", By: by}, port.ErrNotFound)
	r.fails(port.WithdrawPending{Pending: "missing", By: by}, port.ErrNotFound)
	r.fails(port.AnswerPending{Pending: "missing", Text: "x", By: by}, port.ErrNotFound)
	bad := raise
	bad.Subject.Item = "missing"
	r.fails(bad, port.ErrNotFound)
	bad = raise
	bad.Options = nil
	r.fails(bad, port.ErrForm)
	bad = raise
	bad.Subject = port.PendingSubject{Project: proj, TargetBranch: "main", Credential: "c"}
	r.fails(bad, port.ErrForm)
}

func TestCorrectAndDelete(t *testing.T) {
	r := newRig(t)
	task := r.task()
	u := r.unit(task)
	w := r.work(u)
	ws, _ := r.ev(w, port.Started{})
	started, _ := r.do(port.RecordEvent{Item: u, Payload: port.Started{}, By: port.By{Reason: "old"}})
	res, ch := r.do(port.Correct{Event: started.Event, EventFix: &port.EventFix{Reason: ptr("new")}, By: by})
	wantKinds(t, ch, port.LedgerChangeEventCorrected)
	if ch[0].Item != u || !slices.Equal(ch[0].Detail.Fields, []string{"reason"}) || !slices.Equal(res.Changed, []ids.ItemID{u}) {
		t.Errorf("change %+v, want the reason of the event of %s", ch[0], u)
	}
	res, ch = r.do(port.Correct{Event: started.Event, EventFix: &port.EventFix{Reason: ptr("new")}, By: by})
	wantNothing(t, res, ch)
	r.failsMissing(port.Correct{Event: started.Event, EventFix: &port.EventFix{Cause: &port.Cause{Kind: port.CauseKindEvent, Event: "missing"}}, By: by}, port.TargetRoleCause)
	r.fails(port.Correct{Event: started.Event, Decision: "d", EventFix: &port.EventFix{}, DecisionFix: &port.DecisionFix{}, By: by}, port.ErrForm)
	r.fails(port.Correct{By: by}, port.ErrForm)
	r.fails(port.Correct{Event: "missing", EventFix: &port.EventFix{Reason: ptr("x")}, By: by}, port.ErrNotFound)
	r.fails(port.Correct{Decision: "missing", DecisionFix: &port.DecisionFix{Choice: ptr("x")}, By: by}, port.ErrNotFound)

	dec, _ := r.do(port.RecordDecision{Project: proj, Item: u, Source: port.DecisionSourceUser, Question: "q", Choice: "c", By: by})
	res, ch = r.do(port.Correct{Decision: dec.Decision, DecisionFix: &port.DecisionFix{Choice: ptr("d")}, By: by})
	wantKinds(t, ch, port.LedgerChangeDecisionCorrected)
	if !slices.Equal(ch[0].Detail.Fields, []string{"choice"}) || ch[0].Item != u {
		t.Errorf("change %+v, want the choice corrected", ch[0])
	}

	linked, _ := r.ev(u, port.IssueLinked{Issue: port.IssueRef{Ref: "#1"}})
	res, ch = r.do(port.DeleteEvent{Event: linked.Event, By: by})
	wantKinds(t, ch, port.LedgerChangeEventDeleted)
	if ch[0].Detail.EventKind != port.EventIssueLinked || r.unitValues(u).Issue != nil || !slices.Equal(res.Changed, []ids.ItemID{u}) {
		t.Errorf("change %+v issue %v, want the link deleted", ch[0], r.unitValues(u).Issue)
	}
	res, ch = r.do(port.DeleteEvent{Event: linked.Event, By: by})
	wantNothing(t, res, ch)
	r.fails(port.DeleteEvent{Event: "missing", By: by}, port.ErrNotFound)
	r.fails(port.DeleteEvent{Event: linked.Event}, port.ErrForm)

	refused := func(e ids.EventID, want port.DeleteRefusal) {
		t.Helper()
		_, ch, err := r.try(port.DeleteEvent{Event: e, By: by})
		var d *port.DeleteRefusedError
		if !errors.As(err, &d) || d.Refusal != want || len(ch) != 0 || !port.IsRecoverable(err) {
			t.Errorf("delete = %v, want a recoverable refusal %s", err, want)
		}
	}
	refused(r.l.events[u][0].ID, port.DeleteRefusalCreation)
	refused(started.Event, port.DeleteRefusalUnitStart)
	landed, _ := r.ev(u, port.Landed{Base: "a", Tip: "b"})
	refused(landed.Event, port.DeleteRefusalLanding)
	r.do(port.DeleteEvent{Event: ws.Event, By: by})
}

func TestAtomicOnError(t *testing.T) {
	r := newRig(t)
	task := r.task()
	before := r.l.fork()
	_, ch, err := r.try(port.CreateItems{
		Project: proj, By: by,
		Units: []port.NewUnit{{Ref: "a", Task: port.ItemRef{ID: task}, Title: "a", Priority: port.PriorityNormal}},
		Dependencies: []port.NewDependency{{
			Waiting: port.ItemRef{Ref: "a"}, On: port.ItemRef{ID: "missing"},
			Until: port.UntilApproved, Blocks: port.BlocksStart, Reason: "x",
		}},
	})
	var target *port.TargetNotFoundError
	if !errors.As(err, &target) || target.Role != port.TargetRoleCounterpart || !port.IsRecoverable(err) || ch != nil {
		t.Fatalf("err = %v changes %v, want a recoverable missing counterpart", err, ch)
	}
	if !reflect.DeepEqual(r.l, before) {
		t.Error("the ledger changed after a failed write")
	}
}

func TestChangeNumbers(t *testing.T) {
	r := newRig(t)
	control := port.Registrant{Kind: port.RegistrantKindControl, Control: "c"}
	task := r.task()
	_, ch := r.do(port.RecordEvent{Item: task, Payload: port.IssueLinked{Issue: port.IssueRef{Ref: "#1"}}, By: port.By{Registrant: control}})
	if len(ch) != 1 || ch[0].Number != 2 || ch[0].By != control || !ch[0].At.Equal(r.now) {
		t.Fatalf("changes = %+v, want change 2 by the control at the clock", ch)
	}
	u := r.unit(task)
	_, ch = r.ev(u, port.Completed{})
	if len(ch) != 2 || ch[0].Number != 4 || ch[1].Number != 5 {
		t.Errorf("changes = %+v, want numbers 4 and 5", ch)
	}
}

func TestUnknownWrite(t *testing.T) {
	r := newRig(t)
	if _, ch, err := r.l.Apply(nil, t0); err == nil || ch != nil {
		t.Errorf("nil write gave %v and %v, want an error", err, ch)
	}
}
