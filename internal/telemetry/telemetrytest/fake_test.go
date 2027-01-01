package telemetrytest

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/telemetry/queue"
)

var t0 = time.Date(2027, 1, 1, 10, 0, 0, 0, time.UTC)

func cmd(id string, at time.Time) telemetry.Command {
	return telemetry.Command{ToolUseID: id, At: at, CommandText: telemetry.CommandText{Text: id, FullLength: len(id)}}
}

func TestFakeCommandRecords(t *testing.T) {
	f := NewFake()
	f.SetCommands(telemetry.RunCommands{
		Run:   "r1",
		State: telemetry.StateIntact,
		Commands: []telemetry.Command{
			cmd("b", t0.Add(time.Second)),
			cmd("z", t0),
			cmd("a", t0),
		},
	})
	got, err := f.CommandRecords(context.Background(), []ids.RunID{"r1", "missing"})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 {
		t.Fatalf("got %d runs, want only r1: %v", len(got), got)
	}
	rc := got["r1"]
	if rc.State != telemetry.StateIntact {
		t.Fatalf("state %q", rc.State)
	}
	var order []string
	for _, c := range rc.Commands {
		order = append(order, c.ToolUseID)
	}
	if want := []string{"a", "z", "b"}; !reflect.DeepEqual(order, want) {
		t.Fatalf("order %v, want %v", order, want)
	}
	rc.Commands[0].ToolUseID = "changed"
	again, _ := f.CommandRecords(context.Background(), []ids.RunID{"r1"})
	if again["r1"].Commands[0].ToolUseID != "a" {
		t.Fatal("result aliases the fake's storage")
	}
}

func TestFakeCompleteOnFetch(t *testing.T) {
	f := NewFake()
	f.SetCommands(telemetry.RunCommands{Run: "r1", State: telemetry.StatePending, Commands: []telemetry.Command{cmd("a", t0)}})
	f.CompleteOnFetch("r1", telemetry.RunCommands{State: telemetry.StateFilled, Commands: []telemetry.Command{cmd("a", t0), cmd("b", t0.Add(time.Second))}})
	seq := f.ChangeSeq()
	ctx := context.Background()

	first, _ := f.CommandRecords(ctx, []ids.RunID{"r1"})
	if first["r1"].State != telemetry.StatePending || len(first["r1"].Commands) != 1 {
		t.Fatalf("first fetch: %+v", first["r1"])
	}
	if f.ChangeSeq() <= seq {
		t.Fatal("completion did not raise the sequence")
	}
	for i := 0; i < 2; i++ {
		later, _ := f.CommandRecords(ctx, []ids.RunID{"r1"})
		if later["r1"].State != telemetry.StateFilled || len(later["r1"].Commands) != 2 {
			t.Fatalf("later fetch %d: %+v", i, later["r1"])
		}
	}
}

func TestFakeRunDetailsBatch(t *testing.T) {
	f := NewFake()
	f.SetRunDetail(telemetry.RunDetail{Run: "r1", State: telemetry.StateIntact})
	f.SetRunDetail(telemetry.RunDetail{Run: "r2", State: telemetry.StateFilled})
	got, err := f.RunDetails(context.Background(), nil, []ids.RunID{"r1", "r2", "nope", "r1"})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got["r1"].State != telemetry.StateIntact || got["r2"].State != telemetry.StateFilled {
		t.Fatalf("got %+v", got)
	}
	calls := f.Calls()
	if len(calls) != 1 || calls[0].Method != MethodRunDetails {
		t.Fatalf("calls %+v, want one RunDetails call", calls)
	}
	if want := []ids.RunID{"r1", "r2", "nope", "r1"}; !reflect.DeepEqual(calls[0].Runs, want) {
		t.Fatalf("recorded runs %v", calls[0].Runs)
	}
}

func TestFakeRunDetailUnknown(t *testing.T) {
	f := NewFake()
	f.SetRunDetail(telemetry.RunDetail{Run: "r1", State: telemetry.StateIntact})
	if _, err := f.RunDetail(context.Background(), nil, "nope"); !errors.Is(err, telemetry.ErrUnknownRun) {
		t.Fatalf("err %v, want ErrUnknownRun", err)
	}
	d, err := f.RunDetail(context.Background(), nil, "r1")
	if err != nil || d.Run != "r1" {
		t.Fatalf("d=%+v err=%v", d, err)
	}
}

func TestFakeDropCountsRange(t *testing.T) {
	f := NewFake()
	day := func(d int) time.Time { return time.Date(2027, 1, d, 0, 0, 0, 0, time.UTC) }
	f.SetDropCounts(
		telemetry.DropCount{Day: day(3), Reason: telemetry.DropQueueFull, Count: 1},
		telemetry.DropCount{Day: day(2), Reason: telemetry.DropUnknownRun, Count: 2},
		telemetry.DropCount{Day: day(2), Reason: telemetry.DropOversize, Count: 3},
		telemetry.DropCount{Day: day(1), Reason: telemetry.DropOversize, Count: 4},
		telemetry.DropCount{Day: day(4), Reason: telemetry.DropOversize, Count: 5},
	)
	// 2027-01-02 23:00 in UTC-5 is 2027-01-03 04:00 UTC: the range covers days 2 and 3.
	from := time.Date(2027, 1, 2, 5, 0, 0, 0, time.UTC)
	to := time.Date(2027, 1, 2, 23, 0, 0, 0, time.FixedZone("m5", -5*3600))
	got, err := f.DropCounts(context.Background(), nil, from, to)
	if err != nil {
		t.Fatal(err)
	}
	want := []telemetry.DropCount{
		{Day: day(2), Reason: telemetry.DropOversize, Count: 3},
		{Day: day(2), Reason: telemetry.DropUnknownRun, Count: 2},
		{Day: day(3), Reason: telemetry.DropQueueFull, Count: 1},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v\nwant %+v", got, want)
	}
}

func TestFakeWaitChange(t *testing.T) {
	f := NewFake()
	ctx := context.Background()

	f.SetRunDetail(telemetry.RunDetail{Run: "r1"})
	got, err := f.WaitChange(ctx, 0)
	if err != nil || got != f.ChangeSeq() || got == 0 {
		t.Fatalf("immediate: got %d err %v", got, err)
	}

	seen := f.ChangeSeq()
	type result struct {
		seq uint64
		err error
	}
	done := make(chan result)
	go func() {
		s, err := f.WaitChange(ctx, seen)
		done <- result{s, err}
	}()
	select {
	case r := <-done:
		t.Fatalf("returned before a change: %+v", r)
	case <-time.After(20 * time.Millisecond):
	}
	f.SetDropCounts()
	select {
	case r := <-done:
		if r.err != nil || r.seq <= seen {
			t.Fatalf("woke with %+v", r)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("did not wake on change")
	}

	cctx, cancel := context.WithCancel(ctx)
	go func() {
		_, err := f.WaitChange(cctx, f.ChangeSeq())
		done <- result{0, err}
	}()
	cancel()
	select {
	case r := <-done:
		if !errors.Is(r.err, context.Canceled) {
			t.Fatalf("err %v, want context.Canceled", r.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("did not end on context")
	}
}

func TestFakeFailNext(t *testing.T) {
	f := NewFake()
	f.SetRunDetail(telemetry.RunDetail{Run: "r1"})
	boom := errors.New("boom")
	f.FailNext(boom)
	if _, err := f.RunDetails(context.Background(), nil, []ids.RunID{"r1"}); !errors.Is(err, boom) {
		t.Fatalf("err %v, want boom", err)
	}
	if _, err := f.RunDetails(context.Background(), nil, []ids.RunID{"r1"}); err != nil {
		t.Fatalf("second read failed: %v", err)
	}
	if n := len(f.Calls()); n != 2 {
		t.Fatalf("%d calls recorded, want 2", n)
	}
}

func TestFakeFlusher(t *testing.T) {
	var f FakeFlusher
	ctx := context.Background()
	if err := f.Flush(ctx, "r1"); err != nil {
		t.Fatal(err)
	}
	f.SetError(queue.ErrStopped)
	if err := f.Flush(ctx, "r2"); !errors.Is(err, queue.ErrStopped) {
		t.Fatalf("err %v", err)
	}
	if want := []ids.RunID{"r1", "r2"}; !reflect.DeepEqual(f.Flushed(), want) {
		t.Fatalf("flushed %v", f.Flushed())
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); _ = f.Flush(ctx, "r") }()
	}
	wg.Wait()
	if len(f.Flushed()) != 10 {
		t.Fatalf("flushed %d", len(f.Flushed()))
	}
}
