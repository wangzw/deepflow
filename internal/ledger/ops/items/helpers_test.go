package items

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

const testProject ids.ProjectID = "project-p"

var (
	testNow    = time.Date(2026, time.May, 4, 10, 0, 0, 0, time.UTC)
	testEngine = ledger.Registrant{Kind: ledger.RegistrantKindEngine}
)

// testEnv returns an Env at testNow with new testIDs.
func testEnv() model.Env { return model.Env{Now: testNow, IDs: &testIDs{}} }

// testIDs hands out identifiers <kind>-<n> from one counter that starts at 8,
// so their text order differs from the order in which they are handed out.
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

// bookBuilder builds a Book for tests. The records it registers are one minute
// apart and earlier than testNow; every event gets the next Seq of its item.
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
			Projects:     map[ids.ProjectID]bool{testProject: true},
		},
		at: testNow.Add(-24 * time.Hour),
	}
}

func (f *bookBuilder) tick() time.Time {
	f.at = f.at.Add(time.Minute)
	return f.at
}

// item registers an item of kind k under parent, zero for a task, with its
// created event.
func (f *bookBuilder) item(id ids.ItemID, k ledger.ItemKind, parent ids.ItemID) ids.ItemID {
	rec := ledger.ItemRecord{
		ID: id, Kind: k, Project: testProject, Parent: parent, Title: "title of " + string(id),
		CreatedAt: f.tick(), CreatedBy: testEngine,
	}
	switch k {
	case ledger.ItemTask:
		rec.Task = &ledger.TaskFields{Origin: ledger.Origin{Requirement: "requirement-q"}, TargetBranch: "main"}
	case ledger.ItemUnit:
		rec.Unit = &ledger.UnitFields{Priority: ledger.PriorityNormal}
	case ledger.ItemWorkItem:
		rec.WorkItem = &ledger.WorkItemFields{Number: "W1"}
	}
	f.book.Items[id] = rec
	f.event(id, ledger.Created{})
	return id
}

func (f *bookBuilder) task(id ids.ItemID) ids.ItemID { return f.item(id, ledger.ItemTask, "") }

func (f *bookBuilder) unit(id, task ids.ItemID) ids.ItemID { return f.item(id, ledger.ItemUnit, task) }

func (f *bookBuilder) workItem(id, unit ids.ItemID) ids.ItemID {
	return f.item(id, ledger.ItemWorkItem, unit)
}

// event appends an event with payload p to the item and returns its
// identifier, <item>/e<seq>.
func (f *bookBuilder) event(item ids.ItemID, p ledger.Payload) ids.EventID {
	seq := len(f.book.Events[item]) + 1
	id := ids.EventID(fmt.Sprintf("%s/e%d", item, seq))
	f.book.Events[item] = append(f.book.Events[item], ledger.EventRecord{
		ID: id, Item: item, Seq: seq, Kind: p.Kind(), Payload: p,
		By: ledger.By{Registrant: testEngine}, At: f.tick(),
	})
	return id
}

// deleteEvent marks the item's event id deleted.
func (f *bookBuilder) deleteEvent(item ids.ItemID, id ids.EventID) {
	for i, e := range f.book.Events[item] {
		if e.ID == id {
			f.book.Events[item][i].Deleted = &ledger.Deletion{At: f.tick(), By: testEngine, Reason: "registered twice"}
		}
	}
}

// deepCopy returns a copy of v that shares no pointer, slice, map or interface
// value with it, for checking that a Book is left unchanged.
func deepCopy[T any](v T) T {
	src := reflect.ValueOf(&v).Elem()
	dst := reflect.New(src.Type()).Elem()
	copyValue(dst, src)
	return dst.Interface().(T)
}

func copyValue(dst, src reflect.Value) {
	switch src.Kind() {
	case reflect.Pointer:
		if !src.IsNil() {
			dst.Set(reflect.New(src.Type().Elem()))
			copyValue(dst.Elem(), src.Elem())
		}
	case reflect.Slice:
		if !src.IsNil() {
			dst.Set(reflect.MakeSlice(src.Type(), src.Len(), src.Len()))
			for i := range src.Len() {
				copyValue(dst.Index(i), src.Index(i))
			}
		}
	case reflect.Map:
		if !src.IsNil() {
			dst.Set(reflect.MakeMapWithSize(src.Type(), src.Len()))
			for _, k := range src.MapKeys() {
				v := reflect.New(src.Type().Elem()).Elem()
				copyValue(v, src.MapIndex(k))
				dst.SetMapIndex(k, v)
			}
		}
	case reflect.Interface:
		if !src.IsNil() {
			v := reflect.New(src.Elem().Type()).Elem()
			copyValue(v, src.Elem())
			dst.Set(v)
		}
	case reflect.Struct:
		dst.Set(src)
		for i := range src.NumField() {
			if src.Type().Field(i).IsExported() {
				copyValue(dst.Field(i), src.Field(i))
			}
		}
	default:
		dst.Set(src)
	}
}

// fakeDerivation answers from its maps. When err is set, every method returns
// it.
type fakeDerivation struct {
	ended    map[ids.ItemID]bool
	status   map[ids.ItemID]ledger.EventRecord
	versions map[planVersionKey]ledger.PlanVersionState
	err      error
}

type planVersionKey struct {
	item    ids.ItemID
	version int
}

var _ Derivation = (*fakeDerivation)(nil)

func (d *fakeDerivation) Ended(_ *model.Book, item ids.ItemID) (bool, error) {
	if d.err != nil {
		return false, d.err
	}
	return d.ended[item], nil
}

func (d *fakeDerivation) StatusEvent(_ *model.Book, item ids.ItemID) (ledger.EventRecord, bool, error) {
	if d.err != nil {
		return ledger.EventRecord{}, false, d.err
	}
	e, ok := d.status[item]
	return e, ok, nil
}

func (d *fakeDerivation) PlanVersionState(_ *model.Book, item ids.ItemID, version int) (ledger.PlanVersionState, bool, error) {
	if d.err != nil {
		return "", false, d.err
	}
	s, ok := d.versions[planVersionKey{item, version}]
	return s, ok, nil
}

// fakeCycles records the arguments of every call and returns err.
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

// fakeRunner runs a mutation on book with env and returns its writes with
// Changed from changedItems and one change per changed item. When err is set,
// Run returns it without running the mutation.
type fakeRunner struct {
	book *model.Book
	env  model.Env
	err  error
}

var _ model.Runner = (*fakeRunner)(nil)

func (r *fakeRunner) Run(_ context.Context, _ *gorm.DB, m model.Mutation) (model.Applied, error) {
	if r.err != nil {
		return model.Applied{}, r.err
	}
	w, err := m.Apply(r.book, r.env)
	if err != nil {
		return model.Applied{}, err
	}
	applied := model.Applied{Writes: w, Changed: changedItems(w)}
	for _, id := range applied.Changed {
		applied.Changes = append(applied.Changes, ledger.Change{Item: id, By: w.By.Registrant})
	}
	return applied, nil
}

// changedItems returns the items whose records w changes, each once, in
// ascending order.
func changedItems(w model.Writes) []ids.ItemID {
	var out []ids.ItemID
	for _, r := range w.Items {
		out = append(out, r.ID)
	}
	for _, u := range w.ItemUpdates {
		out = append(out, u.New.ID)
	}
	for _, e := range w.Events {
		out = append(out, e.Item)
	}
	for _, c := range w.Constraints {
		out = append(out, c.Key.Waiting)
	}
	for _, c := range w.ConstraintReasons {
		out = append(out, c.Key.Waiting)
	}
	for _, c := range w.ConstraintRemovals {
		out = append(out, c.Key.Waiting)
	}
	slices.Sort(out)
	return slices.Compact(out)
}
