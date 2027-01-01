package decisions

import (
	"fmt"
	"reflect"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// The projects every test Book registers.
const (
	testProject  ids.ProjectID = "project-p"
	otherProject ids.ProjectID = "project-o"
)

var (
	testNow     = time.Date(2026, time.June, 8, 9, 30, 0, 0, time.UTC)
	testEngine  = ledger.Registrant{Kind: ledger.RegistrantKindEngine}
	testRun     = ledger.Registrant{Kind: ledger.RegistrantKindRun, Run: "run-r"}
	testControl = ledger.Registrant{Kind: ledger.RegistrantKindControl, Control: "control-k"}
)

// testEnv returns an Env at testNow with new countingIDs.
func testEnv() model.Env { return model.Env{Now: testNow, IDs: &countingIDs{}} }

// countingIDs hands out identifiers <kind>-<n> from one counter with n counting
// down from 9999, so their text order is the reverse of the order in which
// they are handed out.
type countingIDs struct{ n int }

var _ model.IDSource = (*countingIDs)(nil)

func (s *countingIDs) next(kind string) string {
	s.n++
	return fmt.Sprintf("%s-%04d", kind, 10000-s.n)
}

func (s *countingIDs) ItemID() ids.ItemID             { return ids.ItemID(s.next("item")) }
func (s *countingIDs) EventID() ids.EventID           { return ids.EventID(s.next("event")) }
func (s *countingIDs) HoldID() ids.HoldID             { return ids.HoldID(s.next("hold")) }
func (s *countingIDs) SubmissionID() ids.SubmissionID { return ids.SubmissionID(s.next("submission")) }
func (s *countingIDs) ApprovalID() ids.ApprovalID     { return ids.ApprovalID(s.next("approval")) }
func (s *countingIDs) DecisionID() ids.DecisionID     { return ids.DecisionID(s.next("decision")) }
func (s *countingIDs) PendingID() ids.PendingID       { return ids.PendingID(s.next("pending")) }

// bookBuilder builds a Book for tests. Each record it adds is registered one
// minute after the previous one, all of them a day before testNow.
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
			Projects:     map[ids.ProjectID]bool{testProject: true, otherProject: true},
		},
		at: testNow.Add(-24 * time.Hour),
	}
}

func (f *bookBuilder) tick() time.Time {
	f.at = f.at.Add(time.Minute)
	return f.at
}

// item adds an item of kind k in project p under parent, zero for a task, with
// its created event.
func (f *bookBuilder) item(id ids.ItemID, k ledger.ItemKind, p ids.ProjectID, parent ids.ItemID) ids.ItemID {
	rec := ledger.ItemRecord{
		ID: id, Kind: k, Project: p, Parent: parent, Title: "title of " + string(id),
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

func (f *bookBuilder) task(id ids.ItemID) ids.ItemID {
	return f.item(id, ledger.ItemTask, testProject, "")
}

func (f *bookBuilder) unit(id, task ids.ItemID) ids.ItemID {
	return f.item(id, ledger.ItemUnit, f.book.Items[task].Project, task)
}

func (f *bookBuilder) workItem(id, unit ids.ItemID) ids.ItemID {
	return f.item(id, ledger.ItemWorkItem, f.book.Items[unit].Project, unit)
}

// event appends an event with payload p to the item, registered by the
// engine, and returns its identifier <item>/e<seq>.
func (f *bookBuilder) event(item ids.ItemID, p ledger.Payload) ids.EventID {
	seq := len(f.book.Events[item]) + 1
	id := ids.EventID(fmt.Sprintf("%s/e%d", item, seq))
	f.book.Events[item] = append(f.book.Events[item], ledger.EventRecord{
		ID: id, Item: item, Seq: seq, Kind: p.Kind(), Payload: p,
		By: ledger.By{Registrant: testEngine, Reason: "the engine saw it"}, At: f.tick(),
	})
	return id
}

// decision adds d with identifier id, registered at the next tick.
func (f *bookBuilder) decision(id ids.DecisionID, d ledger.DecisionRecord) ids.DecisionID {
	d.ID, d.RegisteredAt = id, f.tick()
	f.book.Decisions[id] = d
	return id
}

// pending adds p with identifier id, raised at the next tick.
func (f *bookBuilder) pending(id ids.PendingID, p ledger.PendingRecord) ids.PendingID {
	p.ID, p.RaisedAt = id, f.tick()
	f.book.Pendings[id] = p
	return id
}

// deepCopy returns a copy of v that shares no pointer, slice, map or interface
// value with it, for checking that a Book is left unchanged.
func deepCopy[T any](v T) T {
	src := reflect.ValueOf(&v).Elem()
	dst := reflect.New(src.Type()).Elem()
	copyInto(dst, src)
	return dst.Interface().(T)
}

func copyInto(dst, src reflect.Value) {
	switch src.Kind() {
	case reflect.Pointer:
		if !src.IsNil() {
			dst.Set(reflect.New(src.Type().Elem()))
			copyInto(dst.Elem(), src.Elem())
		}
	case reflect.Slice:
		if !src.IsNil() {
			dst.Set(reflect.MakeSlice(src.Type(), src.Len(), src.Len()))
			for i := range src.Len() {
				copyInto(dst.Index(i), src.Index(i))
			}
		}
	case reflect.Map:
		if !src.IsNil() {
			dst.Set(reflect.MakeMapWithSize(src.Type(), src.Len()))
			for _, k := range src.MapKeys() {
				v := reflect.New(src.Type().Elem()).Elem()
				copyInto(v, src.MapIndex(k))
				dst.SetMapIndex(k, v)
			}
		}
	case reflect.Interface:
		if !src.IsNil() {
			v := reflect.New(src.Elem().Type()).Elem()
			copyInto(v, src.Elem())
			dst.Set(v)
		}
	case reflect.Struct:
		dst.Set(src)
		for i := range src.NumField() {
			if src.Type().Field(i).IsExported() {
				copyInto(dst.Field(i), src.Field(i))
			}
		}
	default:
		dst.Set(src)
	}
}
