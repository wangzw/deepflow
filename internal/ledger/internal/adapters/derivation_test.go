package adapters

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/derive"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

const (
	testProject ids.ProjectID = "project-p"
	taskA       ids.ItemID    = "task-a"
	taskB       ids.ItemID    = "task-b"
	taskC       ids.ItemID    = "task-c"
	unitA       ids.ItemID    = "unit-a"
	unitB       ids.ItemID    = "unit-b"
	unitC       ids.ItemID    = "unit-c"
	unitU       ids.ItemID    = "unit-u"
)

var (
	testAt     = time.Date(2027, 1, 2, 3, 4, 5, 6, time.FixedZone("UTC+8", 8*3600))
	testEngine = ledger.Registrant{Kind: ledger.RegistrantKindEngine}
)

// testBook builds a Book of registered tasks and units, each with its created
// event at sequence 1.
type testBook struct{ b *model.Book }

func newTestBook() *testBook {
	return &testBook{b: &model.Book{
		Items:        map[ids.ItemID]ledger.ItemRecord{},
		Events:       map[ids.ItemID][]ledger.EventRecord{},
		PlanVersions: map[ids.ItemID][]ledger.PlanVersionRecord{},
		Projects:     map[ids.ProjectID]bool{testProject: true},
	}}
}

func (tb *testBook) task(id ids.ItemID) *testBook {
	tb.b.Items[id] = ledger.ItemRecord{
		ID: id, Kind: ledger.ItemTask, Project: testProject, Title: "title of " + string(id),
		CreatedAt: testAt, CreatedBy: testEngine, Task: &ledger.TaskFields{Scope: "scope", DoneCriteria: "done"},
	}
	return tb.event(id, ledger.EventCreated, ledger.Created{})
}

func (tb *testBook) unit(id, task ids.ItemID) *testBook {
	tb.b.Items[id] = ledger.ItemRecord{
		ID: id, Kind: ledger.ItemUnit, Project: testProject, Parent: task, Title: "title of " + string(id),
		CreatedAt: testAt, CreatedBy: testEngine, Unit: &ledger.UnitFields{Priority: ledger.PriorityNormal},
	}
	return tb.event(id, ledger.EventCreated, ledger.Created{})
}

func (tb *testBook) event(id ids.ItemID, kind ledger.EventKind, p ledger.Payload) *testBook {
	n := len(tb.b.Events[id]) + 1
	tb.b.Events[id] = append(tb.b.Events[id], ledger.EventRecord{
		ID: ids.EventID(string(id) + "-event-" + string(rune('0'+n))), Item: id, Seq: n, Kind: kind,
		Payload: p, By: ledger.By{Registrant: testEngine}, At: testAt.Add(time.Duration(n) * time.Minute),
	})
	return tb
}

func (tb *testBook) depends(waiting, on ids.ItemID) *testBook {
	tb.b.Constraints = append(tb.b.Constraints, ledger.ConstraintRecord{
		Key:          dependency(waiting, on),
		RegisteredAt: testAt, RegisteredBy: testEngine,
	})
	return tb
}

func dependency(waiting, on ids.ItemID) ledger.ConstraintKey {
	return ledger.ConstraintKey{
		Kind: ledger.ConstraintDependency, Waiting: waiting, Counterpart: on,
		Until: ledger.UntilLanded, Blocks: ledger.BlocksStart,
	}
}

func TestDerivationForwards(t *testing.T) {
	before := newTestBook().task(taskA).b
	w := model.Writes{
		By: ledger.By{Registrant: testEngine},
		Events: []ledger.EventRecord{{
			ID: "event-new", Item: taskA, Seq: 2, Kind: ledger.EventStarted, Payload: ledger.Started{},
			By: ledger.By{Registrant: testEngine}, At: testAt.Add(time.Hour),
		}},
	}
	var d Derivation

	wantAfter, wantErr := derive.Apply(before, w)
	if wantErr != nil {
		t.Fatalf("derive.Apply: %v", wantErr)
	}
	after, err := d.Apply(before, w)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	if after == nil || !reflect.DeepEqual(after, wantAfter) {
		t.Errorf("Apply = %+v, want %+v", after, wantAfter)
	}

	wantChanges, wantErr := derive.Compare(before, wantAfter, w)
	if wantErr != nil || len(wantChanges) == 0 {
		t.Fatalf("derive.Compare = %v, %v; want changes", wantChanges, wantErr)
	}
	changes, err := d.Compare(before, after, w)
	if err != nil {
		t.Fatalf("Compare: %v", err)
	}
	if !reflect.DeepEqual(changes, wantChanges) {
		t.Errorf("Compare = %+v, want %+v", changes, wantChanges)
	}

	wantItems, wantErr := derive.ChangedItems(after, w)
	if wantErr != nil || !reflect.DeepEqual(wantItems, []ids.ItemID{taskA}) {
		t.Fatalf("derive.ChangedItems = %v, %v; want [%s]", wantItems, wantErr, taskA)
	}
	changed, err := d.ChangedItems(after, w)
	if err != nil {
		t.Fatalf("ChangedItems: %v", err)
	}
	if !reflect.DeepEqual(changed, wantItems) {
		t.Errorf("ChangedItems = %v, want %v", changed, wantItems)
	}
}

func TestDerivationPassesErrorsThrough(t *testing.T) {
	before := newTestBook().task(taskA).b
	w := model.Writes{ItemUpdates: []model.ItemUpdate{{
		Old: ledger.ItemRecord{ID: "task-missing"}, New: ledger.ItemRecord{ID: "task-missing"},
	}}}
	var d Derivation
	if _, err := d.Apply(before, w); !errors.Is(err, derive.ErrIncomplete) {
		t.Errorf("Apply error = %v, want one wrapping derive.ErrIncomplete", err)
	}
}
