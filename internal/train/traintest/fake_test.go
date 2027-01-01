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
	since := time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC)
	f.RecentEntriesFunc = func(_ context.Context, _ *gorm.DB, _ ids.ProjectID, endedSince time.Time) ([]train.EntryView, error) {
		return []train.EntryView{{ID: "3", Seq: 3, EndedAt: endedSince}}, nil
	}
	f.EntriesByIDFunc = func(_ context.Context, _ *gorm.DB, _ ids.ProjectID, entries []train.EntryID) ([]train.EntryView, error) {
		return []train.EntryView{{ID: entries[0]}}, nil
	}
	f.SegmentsFunc = func(_ context.Context, _ *gorm.DB, _ ids.ProjectID, segments []train.SegmentID) ([]train.SegmentView, error) {
		return []train.SegmentView{{ID: segments[0], Entry: "4"}}, nil
	}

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
	recent, err := f.RecentEntries(ctx, nil, "p1", since)
	if err != nil || len(recent) != 1 || recent[0].ID != "3" || !recent[0].EndedAt.Equal(since) {
		t.Fatalf("RecentEntries = %+v, %v", recent, err)
	}
	entries, err := f.EntriesByID(ctx, nil, "p1", []train.EntryID{"5"})
	if err != nil || len(entries) != 1 || entries[0].ID != "5" {
		t.Fatalf("EntriesByID = %+v, %v", entries, err)
	}
	segments, err := f.Segments(ctx, nil, "p1", []train.SegmentID{"9"})
	if err != nil || len(segments) != 1 || segments[0].ID != "9" || segments[0].Entry != "4" {
		t.Fatalf("Segments = %+v, %v", segments, err)
	}

	want := []Call{
		{Method: "Submit", Args: []any{req}},
		{Method: "Params", Args: []any{ids.ProjectID("p1")}},
		{Method: "ChangeSeq", Args: nil},
		{Method: "RecentEntries", Args: []any{ids.ProjectID("p1"), since}},
		{Method: "EntriesByID", Args: []any{ids.ProjectID("p1"), []train.EntryID{"5"}}},
		{Method: "Segments", Args: []any{ids.ProjectID("p1"), []train.SegmentID{"9"}}},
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
	recent, err := f.RecentEntries(ctx, nil, "p1", time.Time{})
	if recent != nil || !errors.Is(err, ErrNotScripted) || !strings.Contains(err.Error(), "RecentEntries") {
		t.Fatalf("RecentEntries = %v, %v", recent, err)
	}
	entries, err := f.EntriesByID(ctx, nil, "p1", []train.EntryID{"1"})
	if entries != nil || !errors.Is(err, ErrNotScripted) || !strings.Contains(err.Error(), "EntriesByID") {
		t.Fatalf("EntriesByID = %v, %v", entries, err)
	}
	segments, err := f.Segments(ctx, nil, "p1", []train.SegmentID{"1"})
	if segments != nil || !errors.Is(err, ErrNotScripted) || !strings.Contains(err.Error(), "Segments") {
		t.Fatalf("Segments = %v, %v", segments, err)
	}
	if err := f.Pause(ctx, "p1"); !errors.Is(err, ErrNotScripted) || !strings.Contains(err.Error(), "Pause") {
		t.Fatalf("Pause err = %v", err)
	}
	if got := f.ChangeSeq(); got != 0 {
		t.Fatalf("ChangeSeq = %d, want 0", got)
	}

	const recorded = 7
	calls := f.Calls()
	if len(calls) != recorded || calls[0].Method != "Alight" || calls[1].Method != "ReadEvents" ||
		calls[2].Method != "RecentEntries" || calls[3].Method != "EntriesByID" || calls[4].Method != "Segments" ||
		calls[5].Method != "Pause" {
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
	if got := len(f.Calls()); got != recorded+n {
		t.Fatalf("recorded %d calls, want %d", got, recorded+n)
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
