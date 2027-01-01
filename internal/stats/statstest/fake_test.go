package statstest_test

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/stats"
	"github.com/wangzw/deepflow/internal/stats/statstest"
)

func tenantCtx(t *testing.T) context.Context {
	t.Helper()
	return tenanttest.Enter(t, context.Background(), "tenant-a")
}

func day(y int, m time.Month, d int) stats.Date {
	return stats.Date{Year: y, Month: m, Day: d}
}

func march() *stats.DateRange {
	return &stats.DateRange{From: day(2026, time.March, 1), To: day(2026, time.March, 31)}
}

func cannedResult(scope stats.Scope, dates *stats.DateRange, runs int64) stats.Result {
	return stats.Result{
		Scope:   scope,
		Dates:   dates,
		Summary: stats.Summary{Total: stats.Usage{Runs: runs}},
		Project: &stats.ProjectDetail{UnitsEnded: int(runs)},
	}
}

func mustUsage(t *testing.T, f *statstest.Fake, ctx context.Context, scope stats.Scope, dates *stats.DateRange) stats.Result {
	t.Helper()
	got, err := f.Usage(ctx, nil, scope, dates)
	if err != nil {
		t.Fatalf("Usage(%v, %v): %v", scope, dates, err)
	}
	return got
}

// TestFakeReturnsCannedResult checks that a canned result comes back for exactly
// its scope and range and that any other scope or range is not found.
func TestFakeReturnsCannedResult(t *testing.T) {
	ctx := tenantCtx(t)
	scope := stats.ProjectScope("p1")
	want := cannedResult(scope, march(), 3)

	var f statstest.Fake
	if _, err := f.Usage(ctx, nil, scope, march()); !errors.Is(err, stats.ErrNotFound) {
		t.Fatalf("zero Fake: err = %v, want ErrNotFound", err)
	}
	f.Set(scope, march(), want)

	if got := mustUsage(t, &f, ctx, scope, march()); !reflect.DeepEqual(got, want) {
		t.Errorf("Usage = %+v, want %+v", got, want)
	}
	others := []struct {
		name  string
		scope stats.Scope
		dates *stats.DateRange
	}{
		{"other project", stats.ProjectScope("p2"), march()},
		{"other kind", stats.TaskScope("p1"), march()},
		{"other range", scope, &stats.DateRange{From: day(2026, time.March, 1), To: day(2026, time.March, 30)}},
	}
	for _, o := range others {
		if got, err := f.Usage(ctx, nil, o.scope, o.dates); !errors.Is(err, stats.ErrNotFound) {
			t.Errorf("%s: Usage = %+v, %v, want ErrNotFound", o.name, got, err)
		}
	}
}

// TestFakeRangeKeys checks that a nil range and a one-day range are distinct keys
// and that two ranges with equal dates are the same key.
func TestFakeRangeKeys(t *testing.T) {
	ctx := tenantCtx(t)
	scope := stats.UnitScope("u1")
	oneDay := &stats.DateRange{From: day(2026, time.May, 4), To: day(2026, time.May, 4)}
	all := cannedResult(scope, nil, 7)
	single := cannedResult(scope, oneDay, 1)

	var f statstest.Fake
	f.Set(scope, nil, all)
	f.Set(scope, oneDay, single)

	if got := mustUsage(t, &f, ctx, scope, nil); !reflect.DeepEqual(got, all) {
		t.Errorf("nil range: Usage = %+v, want %+v", got, all)
	}
	equal := &stats.DateRange{From: day(2026, time.May, 4), To: day(2026, time.May, 4)}
	if got := mustUsage(t, &f, ctx, scope, equal); !reflect.DeepEqual(got, single) {
		t.Errorf("one-day range: Usage = %+v, want %+v", got, single)
	}
}

// TestFakeRecordsCalls checks that every call is recorded in order with its
// scope, a copy of its range and the transaction pointer it was given.
func TestFakeRecordsCalls(t *testing.T) {
	ctx := tenantCtx(t)
	tx := &gorm.DB{}
	dates := march()
	var f statstest.Fake
	f.Set(stats.ServiceScope(), nil, stats.Result{Scope: stats.ServiceScope(), Service: &stats.ServiceDetail{}})

	if _, err := f.Usage(ctx, tx, stats.ServiceScope(), nil); err != nil {
		t.Fatalf("Usage: %v", err)
	}
	if _, err := f.Usage(ctx, nil, stats.TaskScope("t1"), dates); !errors.Is(err, stats.ErrNotFound) {
		t.Fatalf("Usage: err = %v, want ErrNotFound", err)
	}
	dates.To = day(2026, time.April, 30)

	calls := f.Calls()
	if len(calls) != 2 {
		t.Fatalf("Calls() has %d entries, want 2: %+v", len(calls), calls)
	}
	if calls[0].Scope != stats.ServiceScope() || calls[0].Dates != nil || calls[0].Tx != tx {
		t.Errorf("first call = %+v, want service scope, nil range, tx %p", calls[0], tx)
	}
	if calls[1].Scope != stats.TaskScope("t1") || calls[1].Dates == nil || *calls[1].Dates != *march() || calls[1].Tx != nil {
		t.Errorf("second call = %+v, want task scope t1, range %v, nil tx", calls[1], *march())
	}
}

// TestFakeFail checks that the error given to Fail replaces every result until
// it is cleared.
func TestFakeFail(t *testing.T) {
	ctx := tenantCtx(t)
	scope := stats.ProjectScope("p1")
	want := cannedResult(scope, nil, 2)
	boom := errors.New("read failed")

	var f statstest.Fake
	f.Set(scope, nil, want)
	f.Fail(boom)
	for _, s := range []stats.Scope{scope, stats.ProjectScope("p2")} {
		if got, err := f.Usage(ctx, nil, s, nil); !errors.Is(err, boom) || !reflect.DeepEqual(got, stats.Result{}) {
			t.Errorf("failing %v: Usage = %+v, %v, want zero result and %v", s, got, err, boom)
		}
	}

	f.Fail(nil)
	if got := mustUsage(t, &f, ctx, scope, nil); !reflect.DeepEqual(got, want) {
		t.Errorf("cleared: Usage = %+v, want %+v", got, want)
	}
}

// TestFakeRequiresTenant checks that a context without a tenant gives an error
// and no result, before the arguments are validated.
func TestFakeRequiresTenant(t *testing.T) {
	scope := stats.ProjectScope("p1")
	var f statstest.Fake
	f.Set(scope, nil, cannedResult(scope, nil, 1))

	cases := []struct {
		name  string
		scope stats.Scope
	}{
		{"canned scope", scope},
		{"invalid scope", stats.ProjectScope("")},
	}
	for _, c := range cases {
		got, err := f.Usage(context.Background(), nil, c.scope, nil)
		if err == nil || errors.Is(err, stats.ErrInvalid) || errors.Is(err, stats.ErrNotFound) {
			t.Errorf("%s: err = %v, want the no-tenant error", c.name, err)
		}
		if !reflect.DeepEqual(got, stats.Result{}) {
			t.Errorf("%s: Usage = %+v, want the zero result", c.name, got)
		}
	}
	if n := len(f.Calls()); n != len(cases) {
		t.Errorf("Calls() has %d entries, want %d", n, len(cases))
	}
}

// TestFakeRejectsInvalidScope checks that an invalid scope or range gives
// stats.ErrInvalid even when a result was set for it or Fail is in effect.
func TestFakeRejectsInvalidScope(t *testing.T) {
	ctx := tenantCtx(t)
	badScope := stats.Scope{Kind: stats.ScopeProject}
	reversed := &stats.DateRange{From: day(2026, time.March, 2), To: day(2026, time.March, 1)}
	var f statstest.Fake
	f.Set(badScope, nil, cannedResult(badScope, nil, 1))
	f.Set(stats.ProjectScope("p1"), reversed, cannedResult(stats.ProjectScope("p1"), reversed, 1))

	cases := []struct {
		name  string
		scope stats.Scope
		dates *stats.DateRange
	}{
		{"project scope without a project", badScope, nil},
		{"unknown kind", stats.Scope{Kind: "team"}, nil},
		{"reversed range", stats.ProjectScope("p1"), reversed},
	}
	for _, fail := range []error{nil, errors.New("read failed")} {
		f.Fail(fail)
		for _, c := range cases {
			if got, err := f.Usage(ctx, nil, c.scope, c.dates); !errors.Is(err, stats.ErrInvalid) || !reflect.DeepEqual(got, stats.Result{}) {
				t.Errorf("%s (Fail %v): Usage = %+v, %v, want zero result and ErrInvalid", c.name, fail, got, err)
			}
		}
	}
}

// TestFakeConcurrentCalls checks that Usage, Set, Fail and Calls can run at the
// same time and that every call is recorded.
func TestFakeConcurrentCalls(t *testing.T) {
	ctx := tenantCtx(t)
	scope := stats.ProjectScope("p1")
	const workers, perWorker = 8, 50
	var f statstest.Fake

	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			for i := range perWorker {
				switch i % 5 {
				case 0:
					f.Set(scope, nil, cannedResult(scope, nil, int64(w)))
				case 1:
					f.Fail(nil)
				case 2:
					_ = f.Calls()
				}
				if _, err := f.Usage(ctx, nil, scope, nil); err != nil && !errors.Is(err, stats.ErrNotFound) {
					t.Errorf("worker %d call %d: %v", w, i, err)
				}
			}
		})
	}
	wg.Wait()

	if n := len(f.Calls()); n != workers*perWorker {
		t.Errorf("Calls() has %d entries, want %d", n, workers*perWorker)
	}
}
