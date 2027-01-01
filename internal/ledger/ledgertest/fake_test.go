package ledgertest

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
)

func tenantCtx(t *testing.T) context.Context {
	t.Helper()
	return tenanttest.Enter(t, context.Background(), tenant.ID("t1"))
}

func TestFakeScripted(t *testing.T) {
	t.Parallel()
	ctx := tenantCtx(t)
	var f Fake
	tx := &gorm.DB{}

	var gotIn ledger.EventInput
	f.RecordEventFunc = func(_ context.Context, gotTx *gorm.DB, in ledger.EventInput) (ledger.EventResult, error) {
		if gotTx != tx {
			t.Errorf("RecordEvent received tx %p, want %p", gotTx, tx)
		}
		gotIn = in
		return ledger.EventResult{Event: "e1", Duplicate: true}, nil
	}
	var gotItems []ids.ItemID
	f.WaitersFunc = func(_ context.Context, _ *gorm.DB, items []ids.ItemID) (map[ids.ItemID][]ids.ItemID, error) {
		gotItems = items
		return map[ids.ItemID][]ids.ItemID{"a": {"b"}}, nil
	}

	var gotEvent ids.EventID
	f.EventFunc = func(_ context.Context, gotTx *gorm.DB, id ids.EventID) (ledger.EventRecord, error) {
		if gotTx != tx {
			t.Errorf("Event received tx %p, want %p", gotTx, tx)
		}
		gotEvent = id
		return ledger.EventRecord{ID: id, Item: "u1", Seq: 3}, nil
	}

	in := ledger.EventInput{Item: "u1", Payload: ledger.Started{}}
	res, err := f.RecordEvent(ctx, tx, in)
	if err != nil || res.Event != "e1" || !res.Duplicate {
		t.Fatalf("RecordEvent = %+v, %v", res, err)
	}
	if !reflect.DeepEqual(gotIn, in) {
		t.Fatalf("RecordEvent received %+v, want %+v", gotIn, in)
	}
	w, err := f.Waiters(ctx, tx, []ids.ItemID{"a"})
	if err != nil || !reflect.DeepEqual(w, map[ids.ItemID][]ids.ItemID{"a": {"b"}}) {
		t.Fatalf("Waiters = %v, %v", w, err)
	}
	if !reflect.DeepEqual(gotItems, []ids.ItemID{"a"}) {
		t.Fatalf("Waiters received %v", gotItems)
	}
	rec, err := f.Event(ctx, tx, "e9")
	if err != nil || rec.ID != "e9" || rec.Item != "u1" || rec.Seq != 3 || gotEvent != "e9" {
		t.Fatalf("Event = %+v, %v (field saw %q)", rec, err, gotEvent)
	}
	if calls := f.Calls(); calls[len(calls)-1].Method != "Event" || !reflect.DeepEqual(calls[len(calls)-1].Args, []any{ids.EventID("e9")}) {
		t.Fatalf("Event call not recorded: %+v", calls)
	}
}

func TestFakeUnscripted(t *testing.T) {
	t.Parallel()
	ctx := tenantCtx(t)
	var f Fake

	res, err := f.CreateItems(ctx, nil, ledger.CreateInput{})
	if !errors.Is(err, ErrNotScripted) || !reflect.DeepEqual(res, ledger.CreateResult{}) {
		t.Fatalf("CreateItems = %+v, %v", res, err)
	}
	items, err := f.Items(ctx, nil, nil)
	if !errors.Is(err, ErrNotScripted) || items != nil {
		t.Fatalf("Items = %v, %v", items, err)
	}
	ev, err := f.Event(ctx, nil, "e1")
	if !errors.Is(err, ErrNotScripted) || !reflect.DeepEqual(ev, ledger.EventRecord{}) {
		t.Fatalf("Event = %+v, %v", ev, err)
	}
	if n := f.ChangeSeq(); n != 0 {
		t.Fatalf("ChangeSeq = %d, want 0", n)
	}
}

func TestFakeRecordsCalls(t *testing.T) {
	t.Parallel()
	ctx := tenantCtx(t)
	var f Fake
	tx := &gorm.DB{}

	_, _ = f.StartWait(ctx, nil, ledger.WaitInput{Unit: "u1", On: "u2"})
	_, _ = f.Holds(ctx, tx, ledger.HoldFilter{})
	_, _ = f.Change(ctx, tx, 9)

	calls := f.Calls()
	if len(calls) != 3 {
		t.Fatalf("got %d calls, want 3", len(calls))
	}
	want := []struct {
		method string
		tx     *gorm.DB
		args   []any
	}{
		{"StartWait", nil, []any{ledger.WaitInput{Unit: "u1", On: "u2"}}},
		{"Holds", tx, []any{ledger.HoldFilter{}}},
		{"Change", tx, []any{int64(9)}},
	}
	for i, w := range want {
		c := calls[i]
		if c.Method != w.method || c.Tx != w.tx || !reflect.DeepEqual(c.Args, w.args) {
			t.Errorf("call %d = %+v, want %+v", i, c, w)
		}
	}
}

func TestFakeRequiresTenant(t *testing.T) {
	t.Parallel()
	var f Fake
	called := false
	f.ReleaseHoldFunc = func(context.Context, *gorm.DB, ledger.HoldReleaseInput) (ledger.Outcome, error) {
		called = true
		return ledger.Outcome{}, nil
	}

	_, err := f.ReleaseHold(context.Background(), nil, ledger.HoldReleaseInput{Hold: "h1"})
	if !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Fatalf("err = %v, want one wrapping tenant.ErrNoTenantInContext", err)
	}
	if called {
		t.Fatal("the function field ran without a tenant")
	}
	if calls := f.Calls(); len(calls) != 1 || calls[0].Method != "ReleaseHold" {
		t.Fatalf("the call was not recorded first: %+v", calls)
	}
}

func TestFakeEventRequiresTenant(t *testing.T) {
	t.Parallel()
	var f Fake
	called := false
	f.EventFunc = func(context.Context, *gorm.DB, ids.EventID) (ledger.EventRecord, error) {
		called = true
		return ledger.EventRecord{}, nil
	}
	_, err := f.Event(context.Background(), nil, "e1")
	if !errors.Is(err, tenant.ErrNoTenantInContext) || called {
		t.Fatalf("Event without a tenant = %v (field ran: %v)", err, called)
	}
	if calls := f.Calls(); len(calls) != 1 || calls[0].Method != "Event" {
		t.Fatalf("the Event call was not recorded first: %+v", calls)
	}
}

// TestFakeWaitChangeWithoutTenant checks that WaitChange runs with a ctx that
// carries no tenant and returns only what changeseq.Waiter allows: unset, it
// blocks until ctx ends and returns ctx.Err(); set, its field's result.
func TestFakeWaitChangeWithoutTenant(t *testing.T) {
	t.Parallel()
	t.Run("unset", func(t *testing.T) {
		t.Parallel()
		var f Fake
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		defer cancel()
		n, err := f.WaitChange(ctx, 5)
		if n != 0 || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("WaitChange = %d, %v; want 0 and the deadline error", n, err)
		}
		calls := f.Calls()
		if len(calls) != 1 || calls[0].Method != "WaitChange" || calls[0].Tx != nil || !reflect.DeepEqual(calls[0].Args, []any{uint64(5)}) {
			t.Fatalf("calls = %+v, want one WaitChange with argument 5", calls)
		}
	})
	t.Run("set", func(t *testing.T) {
		t.Parallel()
		var f Fake
		var gotSeen uint64
		f.WaitChangeFunc = func(_ context.Context, seen uint64) (uint64, error) {
			gotSeen = seen
			return 9, nil
		}
		n, err := f.WaitChange(context.Background(), 5)
		if n != 9 || err != nil || gotSeen != 5 {
			t.Fatalf("WaitChange = %d, %v (field saw %d); want 9, nil (saw 5)", n, err, gotSeen)
		}
		if calls := f.Calls(); len(calls) != 1 || calls[0].Method != "WaitChange" {
			t.Fatalf("calls = %+v, want one WaitChange", calls)
		}
	})
}

func TestFakeConcurrentUse(t *testing.T) {
	t.Parallel()
	ctx := tenantCtx(t)
	var f Fake
	f.DeleteEventFunc = func(context.Context, *gorm.DB, ledger.DeleteInput) (ledger.Outcome, error) {
		return ledger.Outcome{Applied: true}, nil
	}

	const n = 20
	var wg sync.WaitGroup
	for range n {
		wg.Go(func() {
			if _, err := f.DeleteEvent(ctx, nil, ledger.DeleteInput{Event: "e1"}); err != nil {
				t.Errorf("DeleteEvent: %v", err)
			}
			_ = f.Calls()
		})
	}
	wg.Wait()
	if got := len(f.Calls()); got != n {
		t.Fatalf("recorded %d calls, want %d", got, n)
	}
}
