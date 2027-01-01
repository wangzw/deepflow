package stepruntest

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/internal/steprun"
	"github.com/wangzw/deepflow/internal/flow/steps"
)

func tenantContext(t *testing.T) context.Context {
	t.Helper()
	return tenanttest.Enter(t, t.Context(), "tenant-one")
}

func requestFor(key ids.IdempotencyKey) steprun.Request {
	return steprun.Request{
		Project: "p-1",
		Key:     key,
		Origin:  "action-1",
		Timeout: time.Minute,
		Step:    steps.ChangeSizeRequest{Repo: "/repo", Base: "a", Tip: "b"},
	}
}

func TestFakeScripted(t *testing.T) {
	t.Parallel()
	want := steprun.Result{Step: steps.ChangeSize, Ending: steprun.EndResult, Command: "cmd-1"}
	wantErr := errors.New("scripted")
	var got steprun.Request
	f := &Fake{RunFunc: func(_ context.Context, req steprun.Request) (steprun.Result, error) {
		got = req
		return want, wantErr
	}}
	req := requestFor("k#0")
	res, err := f.Run(tenantContext(t), req)
	if !errors.Is(err, wantErr) {
		t.Fatalf("err = %v, want %v", err, wantErr)
	}
	if res.Ending != want.Ending || res.Command != want.Command || res.Step != want.Step {
		t.Fatalf("result = %+v, want %+v", res, want)
	}
	if got.Key != req.Key {
		t.Fatalf("field saw key %q, want %q", got.Key, req.Key)
	}
}

func TestFakeUnscripted(t *testing.T) {
	t.Parallel()
	f := &Fake{}
	res, err := f.Run(tenantContext(t), requestFor("k#0"))
	if !errors.Is(err, ErrNotScripted) {
		t.Fatalf("err = %v, want ErrNotScripted", err)
	}
	if res.Ending != "" || res.Command != "" {
		t.Fatalf("result = %+v, want zero", res)
	}
	if len(f.Calls()) != 1 {
		t.Fatalf("calls = %d, want 1", len(f.Calls()))
	}
}

func TestFakeRequiresTenant(t *testing.T) {
	t.Parallel()
	called := false
	f := &Fake{RunFunc: func(context.Context, steprun.Request) (steprun.Result, error) {
		called = true
		return steprun.Result{Ending: steprun.EndResult}, nil
	}}
	res, err := f.Run(t.Context(), requestFor("k#0"))
	if !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Fatalf("err = %v, want tenant.ErrNoTenantInContext", err)
	}
	if called {
		t.Fatal("RunFunc was called without a tenant")
	}
	if res.Ending != "" {
		t.Fatalf("result = %+v, want zero", res)
	}
	calls := f.Calls()
	if len(calls) != 1 || calls[0].Key != "k#0" {
		t.Fatalf("calls = %+v, want the refused call recorded", calls)
	}
}

func TestFakeRecordsCalls(t *testing.T) {
	t.Parallel()
	fail := errors.New("fail")
	n := 0
	f := &Fake{RunFunc: func(context.Context, steprun.Request) (steprun.Result, error) {
		n++
		if n == 2 {
			return steprun.Result{}, fail
		}
		return steprun.Result{Ending: steprun.EndResult}, nil
	}}
	ctx := tenantContext(t)
	keys := []ids.IdempotencyKey{"a#0", "b#0", "c#0"}
	for _, k := range keys {
		_, _ = f.Run(ctx, requestFor(k))
	}
	calls := f.Calls()
	if len(calls) != len(keys) {
		t.Fatalf("calls = %d, want %d", len(calls), len(keys))
	}
	for i, k := range keys {
		if calls[i].Key != k {
			t.Fatalf("call %d key = %q, want %q", i, calls[i].Key, k)
		}
	}
	calls[0].Key = "changed"
	if f.Calls()[0].Key != "a#0" {
		t.Fatal("Calls returned the internal slice")
	}
}

func TestFakeConcurrentUse(t *testing.T) {
	t.Parallel()
	f := &Fake{RunFunc: func(context.Context, steprun.Request) (steprun.Result, error) {
		return steprun.Result{Ending: steprun.EndResult}, nil
	}}
	ctx := tenantContext(t)
	const workers, each = 8, 25
	var wg sync.WaitGroup
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range each {
				_, _ = f.Run(ctx, requestFor("k#0"))
				_ = f.Calls()
			}
		}()
	}
	wg.Wait()
	if got := len(f.Calls()); got != workers*each {
		t.Fatalf("calls = %d, want %d", got, workers*each)
	}
}
