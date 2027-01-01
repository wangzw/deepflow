package records

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

const (
	projectP ids.ProjectID = "project-p"
	projectQ ids.ProjectID = "project-q"
)

var (
	testNow     = time.Date(2026, time.June, 8, 9, 30, 0, 0, time.UTC)
	testEngine  = ledger.Registrant{Kind: ledger.RegistrantKindEngine}
	testRun     = ledger.Registrant{Kind: ledger.RegistrantKindRun, Run: "run-5"}
	testControl = ledger.Registrant{Kind: ledger.RegistrantKindControl, Control: "pause-2"}
)

// testEnv returns an Env at testNow with new testIDs.
func testEnv() model.Env { return model.Env{Now: testNow, IDs: &testIDs{}} }

// testIDs hands out <kind>-<n> from one counter starting at 8, so the text
// order of the identifiers differs from the order they are handed out in.
type testIDs struct{ n int }

func (s *testIDs) next(kind string) string {
	s.n++
	return fmt.Sprintf("%s-%d", kind, s.n+7)
}

func (s *testIDs) ItemID() ids.ItemID             { return ids.ItemID(s.next("item")) }
func (s *testIDs) EventID() ids.EventID           { return ids.EventID(s.next("event")) }
func (s *testIDs) HoldID() ids.HoldID             { return ids.HoldID(s.next("hold")) }
func (s *testIDs) SubmissionID() ids.SubmissionID { return ids.SubmissionID(s.next("submission")) }
func (s *testIDs) ApprovalID() ids.ApprovalID     { return ids.ApprovalID(s.next("approval")) }
func (s *testIDs) DecisionID() ids.DecisionID     { return ids.DecisionID(s.next("decision")) }
func (s *testIDs) PendingID() ids.PendingID       { return ids.PendingID(s.next("pending")) }

// bookBuilder builds a Book. Its records are one minute apart, a day before
// testNow, so two builders given the same calls build equal Books.
type bookBuilder struct {
	book *model.Book
	at   time.Time
}

func newBook() *bookBuilder {
	return &bookBuilder{
		book: &model.Book{
			Items:        map[ids.ItemID]ledger.ItemRecord{},
			Events:       map[ids.ItemID][]ledger.EventRecord{},
			Holds:        map[ids.HoldID]ledger.HoldRecord{},
			PlanVersions: map[ids.ItemID][]ledger.PlanVersionRecord{},
			Submissions:  map[ids.SubmissionID]ledger.SubmissionRecord{},
			Decisions:    map[ids.DecisionID]ledger.DecisionRecord{},
			Pendings:     map[ids.PendingID]ledger.PendingRecord{},
		},
		at: testNow.Add(-24 * time.Hour),
	}
}

func (f *bookBuilder) tick() time.Time {
	f.at = f.at.Add(time.Minute)
	return f.at
}

// item adds an item of kind k in project p under parent, zero for a task,
// with its created event.
func (f *bookBuilder) item(id ids.ItemID, k ledger.ItemKind, p ids.ProjectID, parent ids.ItemID) {
	rec := ledger.ItemRecord{
		ID: id, Kind: k, Project: p, Parent: parent, Title: "title of " + string(id),
		CreatedAt: f.tick(), CreatedBy: testEngine,
	}
	switch k {
	case ledger.ItemTask:
		rec.Task = &ledger.TaskFields{Origin: ledger.Origin{Requirement: "requirement-r"}, TargetBranch: "main"}
	case ledger.ItemUnit:
		rec.Unit = &ledger.UnitFields{Priority: ledger.PriorityNormal}
	case ledger.ItemWorkItem:
		rec.WorkItem = &ledger.WorkItemFields{Number: "W1"}
	}
	f.book.Items[id] = rec
	f.event(id, ledger.Created{})
}

// event appends an event with payload p to the item and returns its
// identifier, <item>/e<seq>.
func (f *bookBuilder) event(item ids.ItemID, p ledger.Payload) ids.EventID {
	seq := len(f.book.Events[item]) + 1
	id := ids.EventID(fmt.Sprintf("%s/e%d", item, seq))
	f.book.Events[item] = append(f.book.Events[item], ledger.EventRecord{
		ID: id, Item: item, Seq: seq, Kind: p.Kind(), Payload: p, By: ledger.By{Registrant: testEngine}, At: f.tick(),
	})
	return id
}

// constraint adds a constraint record of key with reason, cancelled when
// removed is set.
func (f *bookBuilder) constraint(key ledger.ConstraintKey, reason string, removed bool) {
	c := ledger.ConstraintRecord{Key: key, Reason: reason, RegisteredAt: f.tick(), RegisteredBy: testEngine}
	if removed {
		c.Removed = &ledger.Removal{At: f.tick(), By: testEngine, Reason: "no longer needed"}
	}
	f.book.Constraints = append(f.book.Constraints, c)
}

// fakeDerivation answers from its maps; when err is set every method returns
// it.
type fakeDerivation struct {
	ended    map[ids.ItemID]bool
	versions map[ids.ItemID]map[int]ledger.PlanVersionState
	err      error
}

var _ Derivation = (*fakeDerivation)(nil)

func (d *fakeDerivation) Ended(_ *model.Book, item ids.ItemID) (bool, error) {
	return d.ended[item], d.err
}

func (d *fakeDerivation) PlanVersionState(_ *model.Book, item ids.ItemID, version int) (ledger.PlanVersionState, bool, error) {
	s, ok := d.versions[item][version]
	return s, ok, d.err
}

// fakeCycles records the arguments of each call and returns err.
type fakeCycles struct {
	err   error
	calls []cycleCall
}

type cycleCall struct {
	items          []ledger.ItemRecord
	added, removed []ledger.ConstraintKey
}

var _ Cycles = (*fakeCycles)(nil)

func (c *fakeCycles) CheckCycle(_ *model.Book, items []ledger.ItemRecord, added, removed []ledger.ConstraintKey) error {
	c.calls = append(c.calls, cycleCall{slices.Clone(items), slices.Clone(added), slices.Clone(removed)})
	return c.err
}

// assertError fails t unless err is want or holds an error of want's type equal
// to it, a *ledger.TextError compared by field and problem only, and unless
// both are recoverable or neither is.
func assertError(t *testing.T, err, want error) {
	t.Helper()
	ok := errors.Is(err, want)
	if target := reflect.New(reflect.TypeOf(want)); !ok && errors.As(err, target.Interface()) {
		got := target.Elem().Interface()
		if e, isText := got.(*ledger.TextError); isText {
			got = &ledger.TextError{Field: e.Field, Problem: e.Problem}
		}
		ok = reflect.DeepEqual(got, want)
	}
	if !ok {
		t.Fatalf("error = %v, want %v", err, want)
	}
	if ledger.IsRecoverable(err) != ledger.IsRecoverable(want) {
		t.Fatalf("IsRecoverable(%v) = %t, want %t", err, ledger.IsRecoverable(err), ledger.IsRecoverable(want))
	}
}
