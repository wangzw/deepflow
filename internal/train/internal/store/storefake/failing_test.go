package storefake_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
	"github.com/wangzw/deepflow/internal/train/internal/store/storefake"
	"github.com/wangzw/deepflow/internal/train/internal/store/storetest"
)

var errInjected = errors.New("injected")

func open(t *testing.T) (*storefake.FailingRepository, context.Context) {
	t.Helper()
	s, err := store.New(store.Config{DB: storetest.Open(t), Seq: changeseq.New()})
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	return storefake.Failing(s), tenanttest.Enter(t, t.Context(), "tenant-one")
}

func TestFailingInjectsAndCounts(t *testing.T) {
	r, ctx := open(t)
	r.FailNext("Projects", errInjected, 2)
	for i := range 2 {
		if _, err := r.Projects(ctx, nil); !errors.Is(err, errInjected) {
			t.Fatalf("call %d: %v, want the injected error", i, err)
		}
	}
	if _, err := r.Projects(ctx, nil); err != nil {
		t.Fatalf("call after the injected ones: %v", err)
	}
	if got := r.Calls("Projects"); got != 3 {
		t.Errorf("Calls(Projects) = %d, want 3", got)
	}

	r.FailNext("Transact", errInjected, -1)
	for i := range 3 {
		err := r.Transact(ctx, func(context.Context, *gorm.DB) error { t.Error("fn ran"); return nil })
		if !errors.Is(err, errInjected) {
			t.Fatalf("always, call %d: %v", i, err)
		}
	}
	r.FailNext("Transact", nil, 0)
	if err := r.Transact(ctx, func(context.Context, *gorm.DB) error { return nil }); err != nil {
		t.Errorf("after FailNext with zero times: %v", err)
	}
	if got := r.Calls("Transact"); got != 4 {
		t.Errorf("Calls(Transact) = %d, want 4", got)
	}
}

func TestFailingDelegates(t *testing.T) {
	r, ctx := open(t)
	r.FailNext("PutParams", errInjected, 1)
	at := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	var seen uint64
	if err := r.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
		if err := r.PutParams(ctx, tx, "p", train.DefaultParams()); !errors.Is(err, errInjected) {
			t.Errorf("PutParams: %v, want the injected error", err)
		}
		if err := r.SetPaused(ctx, tx, "p", at); err != nil {
			t.Errorf("SetPaused, not failing: %v", err)
		}
		return nil
	}); err != nil {
		t.Fatalf("Transact: %v", err)
	}
	p, err := r.Project(ctx, nil, "p")
	if err != nil || !p.PausedSince.Equal(at) {
		t.Errorf("Project = %+v, %v; want the delegated SetPaused to be stored", p, err)
	}
	if seen = r.ChangeSeq(); seen == 0 {
		t.Errorf("ChangeSeq = 0 after a committed write")
	}
	if got := r.Calls("PutParams"); got != 1 {
		t.Errorf("Calls(PutParams) = %d, want 1", got)
	}

	err = r.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
		a := store.ActionRecord{Project: "p", Key: "k", Kind: train.ActionPush, CreatedAt: at, FinishedAt: at}
		if _, _, addErr := r.AddAction(ctx, tx, a); addErr != nil {
			return addErr
		}
		renewed, renewErr := r.RenewAction(ctx, tx, a, false)
		if renewErr != nil || renewed.Seq != 2 || !renewed.FinishedAt.IsZero() {
			t.Errorf("RenewAction = %+v, %v; want the delegated renewal", renewed, renewErr)
		}
		_, _, putErr := r.PutBaseCheck(ctx, tx, store.BaseCheckRecord{Project: "p", Base: "b", CommandDigest: "d", RecordedAt: at})
		return putErr
	})
	if err != nil {
		t.Fatalf("Transact: %v", err)
	}
	landed, err := r.LandedEntries(ctx, nil, store.LandedFilter{Project: "p", Target: "main", BeforeUpdate: 1, Min: 1})
	if err != nil || len(landed) != 0 {
		t.Errorf("LandedEntries = %+v, %v; want the delegated empty page", landed, err)
	}
	checks, err := r.BaseChecks(ctx, nil, "p", "d", []train.Commit{"b"})
	if err != nil || len(checks) != 1 {
		t.Errorf("BaseChecks = %+v, %v; want the delegated result", checks, err)
	}
	for _, method := range []string{"RenewAction", "LandedEntries", "BaseChecks"} {
		if got := r.Calls(method); got != 1 {
			t.Errorf("Calls(%s) = %d, want 1", method, got)
		}
	}
}

func TestFailingUnknownMethod(t *testing.T) {
	r, _ := open(t)
	for _, name := range []string{"NoSuchMethod", "", "project"} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("FailNext(%q) did not panic", name)
				}
			}()
			r.FailNext(name, errInjected, 1)
		}()
	}
	defer func() {
		if recover() == nil {
			t.Errorf("Calls of an unknown name did not panic")
		}
	}()
	r.Calls("NoSuchMethod")
}

func TestFailingInjectsEveryErrorMethod(t *testing.T) {
	r, ctx := open(t)
	ctxType := reflect.TypeFor[context.Context]()
	errType := reflect.TypeFor[error]()
	rt := reflect.TypeFor[store.Repository]()
	var checked, skipped []string
	for i := range rt.NumMethod() {
		m := rt.Method(i)
		if m.Type.NumOut() == 0 || m.Type.Out(m.Type.NumOut()-1) != errType {
			skipped = append(skipped, m.Name)
			continue
		}
		checked = append(checked, m.Name)
		t.Run(m.Name, func(t *testing.T) {
			injected := fmt.Errorf("injected into %s", m.Name)
			r.FailNext(m.Name, injected, 1)
			args := make([]reflect.Value, m.Type.NumIn())
			for j := range args {
				if in := m.Type.In(j); in == ctxType {
					args[j] = reflect.ValueOf(ctx)
				} else {
					args[j] = reflect.Zero(in)
				}
			}
			method := reflect.ValueOf(r).MethodByName(m.Name)
			call := method.Call
			if method.Type().IsVariadic() {
				call = method.CallSlice
			}
			out := call(args)
			got, _ := out[len(out)-1].Interface().(error)
			if !errors.Is(got, injected) {
				t.Errorf("%s returned %v, want the injected error", m.Name, got)
			}
			if n := r.Calls(m.Name); n != 1 {
				t.Errorf("Calls(%s) = %d, want 1", m.Name, n)
			}
		})
	}
	if len(checked) == 0 {
		t.Fatal("no method of store.Repository returns an error")
	}
	t.Logf("not returning an error, not injected: %v", skipped)
}
