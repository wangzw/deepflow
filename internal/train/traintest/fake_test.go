package traintest

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
)

func TestFakeScriptedAndRecorded(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	var f Fake

	var gotReq train.SubmitRequest
	f.SubmitFunc = func(_ context.Context, req train.SubmitRequest) (train.SubmitResult, error) {
		gotReq = req
		return train.SubmitResult{Outcome: train.OutcomeApplied, Seq: 7}, nil
	}
	f.ParamsFunc = func(_ context.Context, tx *gorm.DB, project ids.ProjectID) (train.Params, error) {
		return train.DefaultParams(), nil
	}
	f.ChangeSeqFunc = func() uint64 { return 42 }

	req := train.SubmitRequest{Project: "p1", Unit: "u1", Target: "main"}
	res, err := f.Submit(ctx, req)
	if err != nil || res.Seq != 7 || res.Outcome != train.OutcomeApplied {
		t.Fatalf("Submit = %+v, %v", res, err)
	}
	if !reflect.DeepEqual(gotReq, req) {
		t.Fatalf("Submit received %+v, want %+v", gotReq, req)
	}
	p, err := f.Params(ctx, nil, "p1")
	if err != nil || !reflect.DeepEqual(p, train.DefaultParams()) {
		t.Fatalf("Params = %+v, %v", p, err)
	}
	if got := f.ChangeSeq(); got != 42 {
		t.Fatalf("ChangeSeq = %d", got)
	}

	want := []Call{
		{Method: "Submit", Args: []any{req}},
		{Method: "Params", Args: []any{ids.ProjectID("p1")}},
		{Method: "ChangeSeq", Args: nil},
	}
	if got := f.Calls(); !reflect.DeepEqual(got, want) {
		t.Fatalf("Calls = %+v, want %+v", got, want)
	}
}

func TestFakeUnscripted(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	var f Fake

	out, err := f.Alight(ctx, "p1", "u1")
	if out != "" || !errors.Is(err, ErrNotScripted) || !strings.Contains(err.Error(), "Alight") {
		t.Fatalf("Alight = %q, %v", out, err)
	}
	evs, err := f.ReadEvents(ctx, nil, "p1", 0, 10)
	if evs != nil || !errors.Is(err, ErrNotScripted) || !strings.Contains(err.Error(), "ReadEvents") {
		t.Fatalf("ReadEvents = %v, %v", evs, err)
	}
	if err := f.Pause(ctx, "p1"); !errors.Is(err, ErrNotScripted) || !strings.Contains(err.Error(), "Pause") {
		t.Fatalf("Pause err = %v", err)
	}
	if got := f.ChangeSeq(); got != 0 {
		t.Fatalf("ChangeSeq = %d, want 0", got)
	}

	calls := f.Calls()
	if len(calls) != 4 || calls[0].Method != "Alight" || calls[1].Method != "ReadEvents" || calls[2].Method != "Pause" {
		t.Fatalf("Calls = %+v", calls)
	}

	var wg sync.WaitGroup
	const n = 50
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = f.Resume(ctx, "p1")
		}()
	}
	wg.Wait()
	if got := len(f.Calls()); got != 4+n {
		t.Fatalf("recorded %d calls, want %d", got, 4+n)
	}
}

func TestFakeWaitChangeDefault(t *testing.T) {
	t.Parallel()
	var f Fake
	ctx, cancel := context.WithCancel(context.Background())

	type result struct {
		seq uint64
		err error
	}
	done := make(chan result, 1)
	go func() {
		seq, err := f.WaitChange(ctx, 3)
		done <- result{seq, err}
	}()

	select {
	case r := <-done:
		t.Fatalf("WaitChange returned before cancel: %+v", r)
	case <-time.After(50 * time.Millisecond):
	}
	cancel()
	select {
	case r := <-done:
		if !errors.Is(r.err, context.Canceled) {
			t.Fatalf("WaitChange err = %v, want context.Canceled", r.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("WaitChange did not return after cancel")
	}

	f.WaitChangeFunc = func(_ context.Context, seen uint64) (uint64, error) { return seen + 1, nil }
	if seq, err := f.WaitChange(context.Background(), 3); err != nil || seq != 4 {
		t.Fatalf("scripted WaitChange = %d, %v", seq, err)
	}
}
