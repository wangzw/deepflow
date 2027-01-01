package storefake

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/internal/store/storetest"
)

const project ids.ProjectID = "project-a"

var errInjected = errors.New("injected")

// open returns the real store on a fresh database, a Failing over it and a
// tenant context.
func open(t *testing.T) (*store.Store, *Failing, context.Context) {
	t.Helper()
	s, err := store.New(store.Config{DB: storetest.Open(t), Seq: changeseq.New()})
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	return s, NewFailing(s), tenanttest.Enter(t, t.Context(), "tenant-one")
}

func putTimer(ctx context.Context, r store.Repository, key string) error {
	return r.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
		return r.PutTimer(ctx, tx, store.Timer{
			Project: project, Key: key, Kind: "look", DueAt: time.Unix(10, 0).UTC(), Payload: json.RawMessage(`{}`),
		})
	})
}

func TestFailingInjectsAndCounts(t *testing.T) {
	s, f, ctx := open(t)

	f.Fail("Transact", errInjected, 2)
	for i := range 2 {
		if err := putTimer(ctx, f, "timer-b"); !errors.Is(err, errInjected) {
			t.Fatalf("Transact call %d: %v; want the injected error", i+1, err)
		}
	}
	if got, err := s.Timers(ctx, nil, store.TimerFilter{}); err != nil || len(got) != 0 {
		t.Fatalf("Timers after the injected failures: %+v, %v; want none, as no call reached the store", got, err)
	}
	if err := putTimer(ctx, f, "timer-b"); err != nil {
		t.Fatalf("Transact call 3: %v; want it delegated once the two failures are used", err)
	}
	if got := f.Calls("Transact"); got != 3 {
		t.Errorf("Calls(Transact) = %d, want 3 with the failed ones counted", got)
	}

	f.Fail("PutTimer", errInjected, 0)
	for i := range 3 {
		if err := putTimer(ctx, f, "timer-a"); !errors.Is(err, errInjected) {
			t.Fatalf("PutTimer call %d: %v; want the injected error every time", i+1, err)
		}
	}
	if got := f.Calls("PutTimer"); got != 4 {
		t.Errorf("Calls(PutTimer) = %d, want 4", got)
	}
	f.Fail("PutTimer", nil, 0)
	if err := putTimer(ctx, f, "timer-a"); err != nil {
		t.Errorf("PutTimer after the rule was removed: %v", err)
	}

	f.Fail("Timers", errInjected, 1)
	if got, err := f.Timers(ctx, nil, store.TimerFilter{}); !errors.Is(err, errInjected) || got != nil {
		t.Errorf("Timers: %+v, %v; want nil and the injected error", got, err)
	}
	if got, err := f.Timers(ctx, nil, store.TimerFilter{}); err != nil || len(got) != 2 {
		t.Errorf("Timers after one failure: %+v, %v; want the two timers", got, err)
	}
	if got := f.Calls("Timers"); got != 2 {
		t.Errorf("Calls(Timers) = %d, want 2", got)
	}
}

func TestFailingDelegates(t *testing.T) {
	s, f, ctx := open(t)
	f.Fail("PutReport", errInjected, 0)

	before := f.ChangeSeq()
	if err := putTimer(ctx, f, "timer-a"); err != nil {
		t.Fatalf("putTimer through Failing: %v", err)
	}
	if got, want := f.ChangeSeq(), before+1; got != want || s.ChangeSeq() != want {
		t.Errorf("ChangeSeq through Failing = %d, store = %d; want %d from the delegated commit", got, s.ChangeSeq(), want)
	}
	got, err := f.Timers(ctx, nil, store.TimerFilter{})
	if err != nil || len(got) != 1 || got[0].Key != "timer-a" {
		t.Errorf("Timers through Failing: %+v, %v; want the timer written", got, err)
	}
	if next, ok, err := f.NextTimer(ctx, nil); err != nil || !ok || next.Key != "timer-a" {
		t.Errorf("NextTimer through Failing: %+v, %v, %v; want the timer", next, ok, err)
	}

	waitCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	if seq, err := f.WaitChange(waitCtx, before); err != nil || seq != before+1 {
		t.Errorf("WaitChange through Failing: %d, %v; want %d", seq, err, before+1)
	}

	if err := f.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
		return f.PutReport(ctx, tx, store.Report{})
	}); !errors.Is(err, errInjected) {
		t.Errorf("PutReport: %v; want the injected error while the other methods delegate", err)
	}
}

func TestFailingUnknownMethod(t *testing.T) {
	_, f, _ := open(t)
	for _, name := range []string{"Nope", "transact", "", "ChangeSeq"} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("Fail(%q) did not panic", name)
				}
			}()
			f.Fail(name, errInjected, 1)
		}()
	}
}

func TestFailingUnitSide(t *testing.T) {
	s, f, ctx := open(t)
	put := func(r store.Repository) error {
		return r.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
			return r.PutBranchFault(ctx, tx, store.BranchFault{Project: project, TargetBranch: "main", Step: "finding cause", Evidence: json.RawMessage(`{}`), OpenedAt: time.Unix(1, 0).UTC(), UpdatedAt: time.Unix(1, 0).UTC()})
		})
	}

	f.Fail("PutBranchFault", errInjected, 1)
	if err := put(f); !errors.Is(err, errInjected) {
		t.Fatalf("PutBranchFault: %v; want the injected error", err)
	}
	if got, err := s.BranchFaults(ctx, nil, []ids.ProjectID{project}); err != nil || len(got) != 0 {
		t.Fatalf("BranchFaults after the injected failure: %+v, %v; want none", got, err)
	}
	if err := put(f); err != nil {
		t.Fatalf("PutBranchFault after the failure was used: %v", err)
	}
	if got, err := f.BranchFaults(ctx, nil, []ids.ProjectID{project}); err != nil || len(got) != 1 {
		t.Fatalf("BranchFaults through Failing: %+v, %v; want the fault written", got, err)
	}

	f.Fail("PlanBatches", errInjected, 1)
	if got, err := f.PlanBatches(ctx, nil, store.BatchFilter{}); !errors.Is(err, errInjected) || got != nil {
		t.Errorf("PlanBatches: %+v, %v; want nil and the injected error", got, err)
	}
	f.Fail("DeleteUnitRecords", errInjected, 1)
	err := f.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
		return f.DeleteUnitRecords(ctx, tx, project, "unit-a")
	})
	if !errors.Is(err, errInjected) {
		t.Errorf("DeleteUnitRecords: %v; want the injected error", err)
	}
	if got := f.Calls("PutBranchFault"); got != 2 {
		t.Errorf("Calls(PutBranchFault) = %d, want 2", got)
	}
}

// TestFailingTaskSide checks that an injected failure of PutTaskRecord stops
// the first two calls before the store, that later calls are delegated, and
// that the reads and deletes are counted when they reach the real store.
func TestFailingTaskSide(t *testing.T) {
	s, f, ctx := open(t)
	rec := store.TaskRecord{Project: project, Task: "task-a", ArchitectReturned: true, UpdatedAt: time.Unix(1, 0).UTC()}
	put := func() error {
		return f.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error { return f.PutTaskRecord(ctx, tx, rec) })
	}

	f.Fail("PutTaskRecord", errInjected, 2)
	for i := range 2 {
		if err := put(); !errors.Is(err, errInjected) {
			t.Fatalf("PutTaskRecord call %d: %v; want the injected error", i+1, err)
		}
	}
	if got, err := s.TaskRecords(ctx, nil, store.TaskFilter{}); err != nil || len(got) != 0 {
		t.Fatalf("TaskRecords after the injected failures: %+v, %v; want none", got, err)
	}
	if err := put(); err != nil {
		t.Fatalf("PutTaskRecord call 3: %v; want it delegated", err)
	}
	if got := f.Calls("PutTaskRecord"); got != 3 {
		t.Errorf("Calls(PutTaskRecord) = %d, want 3 with the failed ones counted", got)
	}

	got, err := f.TaskRecords(ctx, nil, store.TaskFilter{})
	if err != nil || len(got) != 1 || got[0].Task != rec.Task || !got[0].ArchitectReturned {
		t.Fatalf("TaskRecords through Failing: %+v, %v; want the record written", got, err)
	}
	if _, err := f.UrgentUnits(ctx, nil, store.UrgentFilter{}); err != nil {
		t.Fatalf("UrgentUnits through Failing: %v", err)
	}
	if c, u := f.Calls("TaskRecords"), f.Calls("UrgentUnits"); c != 1 || u != 1 {
		t.Errorf("Calls(TaskRecords) = %d, Calls(UrgentUnits) = %d, want 1 and 1", c, u)
	}

	f.Fail("DeleteTaskRecord", errInjected, 1)
	del := func() error {
		return f.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
			return f.DeleteTaskRecord(ctx, tx, project, rec.Task)
		})
	}
	if err := del(); !errors.Is(err, errInjected) {
		t.Fatalf("DeleteTaskRecord: %v; want the injected error", err)
	}
	if got, err := s.TaskRecords(ctx, nil, store.TaskFilter{}); err != nil || len(got) != 1 {
		t.Fatalf("TaskRecords after the injected delete failure: %+v, %v; want the record kept", got, err)
	}
	if err := del(); err != nil {
		t.Fatalf("DeleteTaskRecord after the failure was used: %v", err)
	}
	if got, err := s.TaskRecords(ctx, nil, store.TaskFilter{}); err != nil || len(got) != 0 {
		t.Fatalf("TaskRecords after the delete: %+v, %v; want none", got, err)
	}
}

// TestFailingInjectsEveryMethod checks that for every method of
// store.Repository that returns an error, a failure injected under the
// method's name makes that method, called on Failing, return exactly the
// injected error, so a method that counts its calls under another name fails
// the test.
func TestFailingInjectsEveryMethod(t *testing.T) {
	repo := reflect.TypeFor[store.Repository]()
	errType := reflect.TypeFor[error]()
	ctxType := reflect.TypeFor[context.Context]()
	s, _, ctx := open(t)
	checked := 0
	for i := range repo.NumMethod() {
		m := repo.Method(i)
		if m.Type.NumOut() == 0 || m.Type.Out(m.Type.NumOut()-1) != errType {
			continue
		}
		checked++
		t.Run(m.Name, func(t *testing.T) {
			f := NewFailing(s)
			injected := fmt.Errorf("injected into %s", m.Name)
			f.Fail(m.Name, injected, 1)
			args := make([]reflect.Value, m.Type.NumIn())
			for j := range args {
				in := m.Type.In(j)
				if in == ctxType {
					args[j] = reflect.ValueOf(ctx)
				} else {
					args[j] = reflect.Zero(in)
				}
			}
			var got error
			func() {
				defer func() {
					if r := recover(); r != nil {
						got = fmt.Errorf("panicked: %v", r)
					}
				}()
				out := reflect.ValueOf(f).MethodByName(m.Name).Call(args)
				got, _ = out[len(out)-1].Interface().(error)
			}()
			if !errors.Is(got, injected) {
				t.Errorf("%s returned %v; want exactly the error injected under its name", m.Name, got)
			}
			if n := f.Calls(m.Name); n != 1 {
				t.Errorf("Calls(%s) = %d, want 1", m.Name, n)
			}
		})
	}
	if checked == 0 {
		t.Errorf("checked %d methods, the Repository has methods that return an error", checked)
	}
}
