package endtoend

import (
	"context"
	"maps"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/derive"
)

// walkRow is one write of the walkthrough script: the call through the tap
// and the changes the change log holds for it, read in the write's own
// transaction.
type walkRow struct {
	Name    string
	Call    tapped
	Changes []ledger.Change
}

// walkRun is a replayed walkthrough: its items and dependencies by name, each
// write, and the event each named row registered or deleted.
type walkRun struct {
	r      *rig
	ctx    context.Context
	items  map[string]ids.ItemID
	keys   map[string]ledger.ConstraintKey
	rows   []walkRow
	events map[string]ids.EventID
	latest int64
	// startable is StartableAt of V on the whole ledger right after the
	// approval of U, and whether V was startable.
	startable   time.Time
	startableOK bool
}

func (run *walkRun) row(name string) walkRow {
	for _, row := range run.rows {
		if row.Name == name {
			return row
		}
	}
	panic("no row " + name)
}

// write commits one write in a transaction of the run's tenant, reads in the
// same transaction the changes it appended, and calls after, when given, with
// the transaction still open.
func (run *walkRun) write(t *testing.T, name string, do func(ctx context.Context, tx *gorm.DB) error, after func(ctx context.Context, tx *gorm.DB)) {
	t.Helper()
	run.r.commit(t, run.ctx, func(ctx context.Context, tx *gorm.DB) error {
		if err := do(ctx, tx); err != nil {
			return err
		}
		changes := run.r.changesAfter(t, ctx, tx, "", run.latest)
		call := run.r.tap.last(t)
		run.rows = append(run.rows, walkRow{Name: name, Call: call, Changes: changes})
		if n := len(changes); n > 0 {
			run.latest = changes[n-1].Number
		}
		if e := call.Applied.Writes.Events; len(e) > 0 {
			run.events[name] = e[0].ID
		}
		if d := call.Applied.Writes.Deletions; len(d) > 0 {
			run.events[name] = d[0].Event
		}
		if after != nil {
			after(ctx, tx)
		}
		return nil
	})
}

// event registers a payload on the named item of the run.
func (run *walkRun) event(t *testing.T, name, item string, p ledger.Payload, by ledger.By) {
	t.Helper()
	run.write(t, name, func(ctx context.Context, tx *gorm.DB) error {
		_, err := run.r.w.RecordEvent(ctx, tx, ledger.EventInput{Item: run.items[item], Payload: p, By: by})
		return err
	}, nil)
}

var walkControl = ledger.Registrant{Kind: ledger.RegistrantKindControl, Control: "control-user"}

func walkByControl(reason string) ledger.By {
	return ledger.By{Registrant: walkControl, Reason: reason}
}

// walkReplay builds a rig and replays design-ledger's walkthrough on it: the
// setup, the seven rows of the first table and the three rows of the second.
// Units X and Y and their task are created with the first task, so the second
// table needs no setup of its own; the rows of the second table come after the
// first table's.
func walkReplay(t *testing.T) (run *walkRun) {
	t.Helper()
	r := newRig(t)
	run = &walkRun{
		r: r, ctx: tenanttest.Enter(t, context.Background(), tenantA),
		items: map[string]ids.ItemID{}, keys: map[string]ledger.ConstraintKey{}, events: map[string]ids.EventID{},
	}
	origin := ledger.Origin{Requirement: "requirement-r"}

	var created ledger.CreateResult
	run.write(t, "setup-create-p", func(ctx context.Context, tx *gorm.DB) error {
		var err error
		created, err = r.w.CreateItems(ctx, tx, ledger.CreateInput{
			Project: projectP,
			Tasks: []ledger.NewTask{
				{Ref: "T", Title: "Task T", Origin: origin, TargetBranch: "main"},
				{Ref: "T2", Title: "Task T2", Origin: origin, TargetBranch: "main"},
			},
			Units: []ledger.NewUnit{
				{Ref: "U", Task: ledger.ItemRef{Ref: "T"}, Title: "Unit U"},
				{Ref: "V", Task: ledger.ItemRef{Ref: "T"}, Title: "Unit V"},
				{Ref: "X", Task: ledger.ItemRef{Ref: "T2"}, Title: "Unit X"},
				{Ref: "Y", Task: ledger.ItemRef{Ref: "T2"}, Title: "Unit Y"},
			},
			Dependencies: []ledger.NewDependency{
				{Waiting: ledger.ItemRef{Ref: "V"}, On: ledger.ItemRef{Ref: "U"}, Until: ledger.UntilApproved, Blocks: ledger.BlocksStart, Reason: "V uses the code of U"},
				{Waiting: ledger.ItemRef{Ref: "V"}, On: ledger.ItemRef{Ref: "U"}, Until: ledger.UntilBoarded, Blocks: ledger.BlocksBoard, Reason: "V boards after U"},
				{Waiting: ledger.ItemRef{Ref: "X"}, On: ledger.ItemRef{Ref: "Y"}, Until: ledger.UntilApproved, Blocks: ledger.BlocksStart, Reason: "X uses the code of Y"},
			},
			By: engine,
		})
		return err
	}, nil)
	for ref, id := range created.Items {
		run.items[ref] = id
	}
	key := func(waiting, counterpart string, until ledger.Until, blocks ledger.Blocks) ledger.ConstraintKey {
		return ledger.ConstraintKey{
			Kind: ledger.ConstraintDependency, Waiting: run.items[waiting], Counterpart: run.items[counterpart],
			Until: until, Blocks: blocks,
		}
	}
	run.keys["d1"] = key("V", "U", ledger.UntilApproved, ledger.BlocksStart)
	run.keys["d2"] = key("V", "U", ledger.UntilBoarded, ledger.BlocksBoard)
	run.keys["d4"] = key("X", "Y", ledger.UntilApproved, ledger.BlocksStart)

	run.write(t, "setup-create-q", func(ctx context.Context, tx *gorm.DB) error {
		res, err := r.w.CreateItems(ctx, tx, ledger.CreateInput{
			Project: projectQ,
			Tasks:   []ledger.NewTask{{Ref: "TQ", Title: "Task TQ", Origin: origin, TargetBranch: "main"}},
			Units:   []ledger.NewUnit{{Ref: "W", Task: ledger.ItemRef{Ref: "TQ"}, Title: "Unit W"}},
			Dependencies: []ledger.NewDependency{{
				Waiting: ledger.ItemRef{Ref: "W"}, On: ledger.ItemRef{ID: run.items["U"]},
				Until: ledger.UntilLanded, Blocks: ledger.BlocksStart, Reason: "W uses the code of U",
			}},
			By: engine,
		})
		for ref, id := range res.Items {
			run.items[ref] = id
		}
		return err
	}, nil)
	run.keys["d3"] = key("W", "U", ledger.UntilLanded, ledger.BlocksStart)

	plan := func(name, unit string) {
		run.write(t, name, func(ctx context.Context, tx *gorm.DB) error {
			_, err := r.w.RegisterPlanVersion(ctx, tx, ledger.PlanVersionInput{
				Item: run.items[unit], CopyPath: "plans/" + unit + ".md", Digest: "digest-" + unit, By: engine,
			})
			return err
		}, nil)
	}
	plan("setup-plan-v", "V")
	run.event(t, "setup-activate-v", "V", ledger.PlanActivated{Version: 1}, engine)
	plan("setup-plan-u", "U")
	run.event(t, "setup-start-u", "U", ledger.Started{}, engine)
	plan("setup-plan-y", "Y")
	plan("setup-plan-y2", "Y")
	run.event(t, "setup-start-y", "Y", ledger.Started{}, engine)

	submit := func(name, unit string) ids.SubmissionID {
		var res ledger.SubmissionResult
		run.write(t, name, func(ctx context.Context, tx *gorm.DB) error {
			var err error
			res, err = r.w.RegisterSubmission(ctx, tx, ledger.SubmissionInput{Unit: run.items[unit], PlanVersion: 1, By: engine})
			return err
		}, nil)
		return res.Submission
	}
	submitY := submit("setup-submit-y", "Y")

	// The first table.
	subU := submit("u-submitted", "U")
	run.write(t, "u-approved", func(ctx context.Context, tx *gorm.DB) error {
		_, err := r.w.RecordEvent(ctx, tx, ledger.EventInput{
			Item: run.items["U"], Payload: ledger.Approved{Submission: subU}, By: engine,
		})
		return err
	}, func(ctx context.Context, tx *gorm.DB) {
		at, ok, err := derive.StartableAt(r.whole(t, ctx, tx), run.items["V"])
		if err != nil {
			t.Errorf("StartableAt(V) after the approval: %v", err)
		}
		run.startable, run.startableOK = at, ok
	})
	boarded := ledger.Boarded{TargetBranch: "main", Segment: "segment-1", Base: "base-1", Tip: "tip-1"}
	run.event(t, "u-boarded", "U", boarded, engine)
	run.event(t, "u-voided", "U", ledger.Voided{Segment: "segment-1", Reason: "the segment before it failed"}, engine)
	boarded.Segment = "segment-2"
	run.event(t, "u-reboarded", "U", boarded, engine)
	run.event(t, "u-landed", "U", ledger.Landed{Base: "base-2", Tip: "tip-2"}, engine)
	run.event(t, "v-cancelled", "V", ledger.Cancelled{}, walkByControl("V is not needed any more"))

	// The second table.
	run.event(t, "y-approved", "Y", ledger.Approved{Submission: submitY}, engine)
	run.write(t, "y-approval-deleted", func(ctx context.Context, tx *gorm.DB) error {
		_, err := r.w.DeleteEvent(ctx, tx, ledger.DeleteInput{Event: run.events["y-approved"], By: walkByControl("registered by mistake")})
		return err
	}, nil)
	run.event(t, "y-cancelled", "Y", ledger.Cancelled{}, walkByControl("Y is not needed any more"))
	// A write whose scope has no Closure (C-10(2)).
	run.write(t, "y-repointed", func(ctx context.Context, tx *gorm.DB) error {
		_, err := r.w.RepointSubmission(ctx, tx, ledger.RepointInput{Submission: submitY, PlanVersion: 2, By: engine})
		return err
	}, nil)

	return run
}

// walkWant is one change a row of the walkthrough's tables appends: its
// project, item, kind, the event kind of an event change, and for a constraint
// change the dependency and the row whose event on the counterpart caused it.
type walkWant struct {
	Project ids.ProjectID
	Item    string
	Kind    ledger.ChangeKind
	Event   ledger.EventKind
	Key     string
	Cause   string
}

func walkEvent(item string, kind ledger.EventKind) walkWant {
	return walkWant{Project: projectP, Item: item, Kind: ledger.ChangeEvent, Event: kind}
}

func walkConstraint(project ids.ProjectID, item string, kind ledger.ChangeKind, key, cause string) walkWant {
	return walkWant{Project: project, Item: item, Kind: kind, Key: key, Cause: cause}
}

// walkTable is the "追加的变化" column of both tables, by row.
var walkTable = []struct {
	Row  string
	Want []walkWant
}{
	{"u-submitted", []walkWant{walkEvent("U", ledger.EventSubmitted)}},
	{"u-approved", []walkWant{
		walkEvent("U", ledger.EventApproved),
		walkConstraint(projectP, "V", ledger.ChangeConstraintMet, "d1", "u-approved"),
	}},
	{"u-boarded", []walkWant{
		walkEvent("U", ledger.EventBoarded),
		walkConstraint(projectP, "V", ledger.ChangeConstraintMet, "d2", "u-boarded"),
	}},
	{"u-voided", []walkWant{
		walkEvent("U", ledger.EventVoided),
		walkConstraint(projectP, "V", ledger.ChangeConstraintUnmet, "d2", "u-voided"),
	}},
	{"u-reboarded", []walkWant{
		walkEvent("U", ledger.EventBoarded),
		walkConstraint(projectP, "V", ledger.ChangeConstraintMet, "d2", "u-reboarded"),
	}},
	{"u-landed", []walkWant{
		walkEvent("U", ledger.EventLanded),
		walkConstraint(projectQ, "W", ledger.ChangeConstraintMet, "d3", "u-landed"),
	}},
	{"v-cancelled", []walkWant{
		walkEvent("V", ledger.EventCancelled),
		{Project: projectP, Item: "T", Kind: ledger.ChangeUnitsEnded},
	}},
	{"y-approved", []walkWant{
		walkEvent("Y", ledger.EventApproved),
		walkConstraint(projectP, "X", ledger.ChangeConstraintMet, "d4", "y-approved"),
	}},
	{"y-approval-deleted", []walkWant{
		{Project: projectP, Item: "Y", Kind: ledger.ChangeEventDeleted, Event: ledger.EventApproved},
		walkConstraint(projectP, "X", ledger.ChangeConstraintUnmet, "d4", "y-approval-deleted"),
	}},
	{"y-cancelled", []walkWant{
		walkEvent("Y", ledger.EventCancelled),
		walkConstraint(projectP, "X", ledger.ChangeConstraintNeverMet, "d4", "y-cancelled"),
	}},
}

// TestWalkthroughChanges replays the two tables of design-ledger's walkthrough
// through the writers and compares the changes each row appends, in order and
// number after number, with the tables' "追加的变化" column.
func TestWalkthroughChanges(t *testing.T) {
	run := walkReplay(t)
	for _, tc := range walkTable {
		row := run.row(tc.Row)
		if len(row.Changes) != len(tc.Want) {
			t.Errorf("row %s appended %d changes %+v, want %d", tc.Row, len(row.Changes), row.Changes, len(tc.Want))
			continue
		}
		if !reflect.DeepEqual(row.Changes, row.Call.Applied.Changes) {
			t.Errorf("row %s: changes read back = %+v, want those the write returned %+v", tc.Row, row.Changes, row.Call.Applied.Changes)
		}
		for i, want := range tc.Want {
			got := row.Changes[i]
			if i > 0 && got.Number != row.Changes[i-1].Number+1 {
				t.Errorf("row %s: change %d numbered %d after %d", tc.Row, i, got.Number, row.Changes[i-1].Number)
			}
			if got.Project != want.Project || got.Item != run.items[want.Item] || got.Kind != want.Kind {
				t.Errorf("row %s change %d = project %q item %q kind %q, want project %q item %q (%s) kind %q",
					tc.Row, i, got.Project, got.Item, got.Kind, want.Project, run.items[want.Item], want.Item, want.Kind)
			}
			if got.Detail.EventKind != want.Event {
				t.Errorf("row %s change %d event kind = %q, want %q", tc.Row, i, got.Detail.EventKind, want.Event)
			}
			if want.Key == "" {
				if got.Detail.Constraint != nil || got.Detail.CausedBy != nil {
					t.Errorf("row %s change %d names a constraint %+v caused by %+v, want none", tc.Row, i, got.Detail.Constraint, got.Detail.CausedBy)
				}
				continue
			}
			key := run.keys[want.Key]
			if got.Detail.Constraint == nil || *got.Detail.Constraint != key {
				t.Errorf("row %s change %d constraint = %+v, want %s %+v", tc.Row, i, got.Detail.Constraint, want.Key, key)
			}
			cause := &ledger.EventRef{Item: key.Counterpart, Event: run.events[want.Cause]}
			if !reflect.DeepEqual(got.Detail.CausedBy, cause) {
				t.Errorf("row %s change %d caused by %+v, want the event of row %s %+v", tc.Row, i, got.Detail.CausedBy, want.Cause, cause)
			}
		}
	}

	approval := run.row("u-approved").Call.Applied.Writes.Events[0]
	if !run.startableOK || !run.startable.Equal(approval.At) {
		t.Errorf("StartableAt(V) after the approval = %v (%v), want the approval's time %v", run.startable, run.startableOK, approval.At)
	}
}

// TestWalkthroughScopesSatisfyDerive checks, for every write of the script,
// that the Book the store loaded for the write's own scope satisfies every
// derive function, and so does the Book derive.Apply makes of it.
func TestWalkthroughScopesSatisfyDerive(t *testing.T) {
	run := walkReplay(t)
	var closures int
	for _, row := range run.rows {
		if row.Call.Scope.Closure {
			closures++
		}
		for _, err := range walkSweepCall(row.Call) {
			t.Errorf("write %s: %v", row.Name, err)
		}
	}
	if closures == 0 || closures == len(run.rows) {
		t.Errorf("%d of the %d writes have a scope with Closure, want some of them and not all", closures, len(run.rows))
	}
	if !slices.ContainsFunc(run.rows, func(row walkRow) bool { return !row.Call.Scope.Closure }) {
		t.Error("no write of the script has a scope without Closure")
	}

	// Control: the sweep notices a record the scope should have brought.
	call := run.row("u-approved").Call
	short := *call.Book
	short.Events = maps.Clone(call.Book.Events)
	delete(short.Events, run.items["U"])
	if errs := walkSweepBook(&short, call.Scope, nil); !walkIncomplete(errs) {
		t.Errorf("the sweep of a Book without the events of U returned %v, want an error wrapping derive.ErrIncomplete", errs)
	}
}
