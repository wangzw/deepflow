package queue

import (
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/telemetry"
)

var testNow = time.Date(2027, 1, 1, 13, 30, 0, 0, time.FixedZone("x", 8*3600))

func fixedNow() time.Time { return testNow }

func batch(run string, n int) Batch {
	b := Batch{Tenant: "t1", Run: ids.RunID(run)}
	for i := 0; i < n; i++ {
		b.Events = append(b.Events, Event{Sequence: int64(i + 1)})
	}
	return b
}

func TestQueueRecordKey(t *testing.T) {
	type key struct {
		run ids.RunID
		seq int64
	}
	k := func(b Batch, i int) key { return key{b.Run, b.Events[i].Key()} }
	a, a2, other := batch("r1", 2), batch("r1", 2), batch("r2", 2)
	if k(a, 0) != k(a2, 0) {
		t.Error("same run and sequence must give the same key")
	}
	if k(a, 0) == k(a, 1) {
		t.Error("different sequence must differ")
	}
	if k(a, 0) == k(other, 0) {
		t.Error("different run must differ")
	}
	if a.Len() != 2 {
		t.Errorf("Len = %d", a.Len())
	}
}

func TestOfferRefusesOverCapacityAndRecordsDrop(t *testing.T) {
	q := New(5, fixedNow)
	if !q.Offer(batch("r1", 3)) {
		t.Fatal("first offer refused")
	}
	if q.Offer(batch("r2", 3)) {
		t.Fatal("offer over capacity accepted")
	}
	if q.Offer(batch("r3", 6)) {
		t.Fatal("batch larger than capacity accepted")
	}
	if !q.Offer(batch("r4", 2)) {
		t.Fatal("offer filling the queue refused")
	}
	if q.Len() != 5 {
		t.Errorf("Len = %d, want 5", q.Len())
	}
	drops := q.TakeDrops()
	if len(drops) != 2 {
		t.Fatalf("drops = %+v", drops)
	}
	wantDay := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	for i, want := range []Drop{
		{Tenant: "t1", Run: "r2", Day: wantDay, Reason: telemetry.DropQueueFull, Count: 3},
		{Tenant: "t1", Run: "r3", Day: wantDay, Reason: telemetry.DropQueueFull, Count: 6},
	} {
		if drops[i] != want {
			t.Errorf("drop %d = %+v, want %+v", i, drops[i], want)
		}
	}
}

func TestTakeKeepsOrderAndBatches(t *testing.T) {
	q := New(100, fixedNow)
	for _, r := range []string{"r1", "r2", "r3"} {
		q.Offer(batch(r, 2))
	}
	got := q.Take(4)
	if len(got) != 2 || got[0].Run != "r1" || got[1].Run != "r2" || got[0].Len() != 2 {
		t.Fatalf("got %+v", got)
	}
	if q.Len() != 2 {
		t.Errorf("Len = %d", q.Len())
	}
	got = q.Take(100)
	if len(got) != 1 || got[0].Run != "r3" {
		t.Fatalf("got %+v", got)
	}
	if got = q.Take(100); got != nil {
		t.Errorf("empty queue gave %+v", got)
	}
}

func TestTakeLimitTakesAtLeastOneBatch(t *testing.T) {
	q := New(100, fixedNow)
	q.Offer(batch("r1", 10))
	q.Offer(batch("r2", 1))
	got := q.Take(3)
	if len(got) != 1 || got[0].Run != "r1" {
		t.Fatalf("got %+v", got)
	}
	if got = q.Take(0); len(got) != 1 || got[0].Run != "r2" {
		t.Fatalf("got %+v", got)
	}
}

func TestReadySignalsAfterOffer(t *testing.T) {
	q := New(2, fixedNow)
	select {
	case <-q.Ready():
		t.Fatal("signalled before any offer")
	default:
	}
	q.Offer(batch("r1", 1))
	q.Offer(batch("r2", 1))
	select {
	case <-q.Ready():
	default:
		t.Fatal("not signalled after offer")
	}
	select {
	case <-q.Ready():
		t.Fatal("signals must merge into one")
	default:
	}
	q.Offer(batch("r3", 1)) // refused
	select {
	case <-q.Ready():
		t.Fatal("signalled after a refused offer")
	default:
	}
}

func TestDropAggregationPerKey(t *testing.T) {
	q := New(1, fixedNow)
	day1 := time.Date(2027, 1, 1, 23, 0, 0, 0, time.UTC)
	day2 := day1.Add(2 * time.Hour)
	q.RecordDrop(Drop{Tenant: "t1", Run: "r1", Day: day1, Reason: telemetry.DropWriteFailed, Count: 2})
	q.RecordDrop(Drop{Tenant: "t1", Run: "r1", Day: day1.Add(-time.Hour), Reason: telemetry.DropWriteFailed, Count: 3})
	q.RecordDrop(Drop{Tenant: "t1", Run: "r1", Day: day2, Reason: telemetry.DropWriteFailed, Count: 1})
	q.RecordDrop(Drop{Tenant: "t1", Run: "r1", Day: day1, Reason: telemetry.DropNoSequence, Count: 1})
	q.RecordDrop(Drop{Tenant: "t2", Run: "r1", Day: day1, Reason: telemetry.DropWriteFailed, Count: 1})
	q.RecordDrop(Drop{Run: "", Day: day1, Reason: telemetry.DropOversize, Count: 1})
	got := q.TakeDrops()
	if len(got) != 5 {
		t.Fatalf("got %d aggregates: %+v", len(got), got)
	}
	if got[0].Count != 5 || got[0].Day != time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC) {
		t.Errorf("first aggregate = %+v", got[0])
	}
	if got[1].Day != time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC) {
		t.Errorf("second aggregate = %+v", got[2])
	}
	if got[4].Tenant != tenant.ID("") || got[4].Run != "" {
		t.Errorf("service level drop = %+v", got[4])
	}
	if again := q.TakeDrops(); len(again) != 0 {
		t.Errorf("TakeDrops did not clear: %+v", again)
	}
}

func TestQueueConcurrentOffers(t *testing.T) {
	const workers, per = 8, 50
	q := New(workers*per*2, fixedNow)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < per; i++ {
				if !q.Offer(batch("r", 2)) {
					t.Error("offer refused within capacity")
				}
			}
		}()
	}
	taken := 0
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	for finished := false; !finished; {
		select {
		case <-done:
			finished = true
		default:
			for _, b := range q.Take(10) {
				taken += b.Len()
			}
		}
	}
	for _, b := range q.Take(1 << 20) {
		taken += b.Len()
	}
	if taken != workers*per*2 {
		t.Errorf("took %d events, want %d", taken, workers*per*2)
	}
	if q.Len() != 0 {
		t.Errorf("Len = %d", q.Len())
	}
}
