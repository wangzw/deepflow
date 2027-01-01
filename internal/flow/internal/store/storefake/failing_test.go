package storefake

import (
	"context"
	"encoding/json"
	"errors"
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
