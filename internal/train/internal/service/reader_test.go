package service

import (
	"context"
	"errors"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
)

// TestReadEventsInCallerTx checks that ReadEvents reads in the caller's
// transaction, a write transaction with events no one else can see yet
// included, and in its own read-only one when the caller has none.
func TestReadEventsInCallerTx(t *testing.T) {
	b := newBench(t)
	b.seedTip("main")
	b.submit(request(unitA, approval1, "main"))
	if _, err := b.svc.Alight(b.ctx, projectOne, unitA); err != nil {
		t.Fatalf("Alight: %v", err)
	}
	fetch, _ := last[core.Fetch](b.rec)
	b.deliver("main", core.FetchDone{Key: fetch.Key()})
	committed, err := b.svc.ReadEvents(b.ctx, nil, projectOne, 0, 1000)
	if err != nil || len(committed) != 1 {
		t.Fatalf("ReadEvents(nil tx) = %+v, %v; want the yielded event", committed, err)
	}

	errRollBack := errors.New("roll back")
	ev := train.Event{
		Kind: train.EventYielded, At: epoch, Payload: train.YieldedPayload{Cause: train.YieldAlight},
		Entry: &train.EntryRef{Unit: unitA, Approval: approval1, Target: "main"},
	}
	err = b.repo.Transact(b.ctx, func(ctx context.Context, tx *gorm.DB) error {
		if _, appendErr := b.repo.AppendEvents(ctx, tx, projectOne, []train.Event{ev}); appendErr != nil {
			t.Errorf("AppendEvents: %v", appendErr)
		}
		inside, readErr := b.svc.ReadEvents(ctx, tx, projectOne, 0, 1000)
		if readErr != nil || len(inside) != 2 {
			t.Errorf("ReadEvents in the write transaction = %d events, %v; want the committed one and the new one", len(inside), readErr)
		}
		return errRollBack
	})
	if !errors.Is(err, errRollBack) {
		t.Fatalf("Transact = %v, want the rollback error", err)
	}
	err = b.repo.ReadOnly(b.ctx, func(tx *gorm.DB) error {
		got, readErr := b.svc.ReadEvents(b.ctx, tx, projectOne, committed[0].Seq-1, 1)
		if readErr != nil || len(got) != 1 || got[0].Seq != committed[0].Seq {
			t.Errorf("ReadEvents in a read-only transaction = %+v, %v; want the committed event", got, readErr)
		}
		return readErr
	})
	if err != nil {
		t.Fatalf("ReadOnly: %v", err)
	}
}

// TestReadEventsValidates checks the bounds of after and limit.
func TestReadEventsValidates(t *testing.T) {
	b := newBench(t)
	tests := []struct {
		name         string
		after, limit int
		valid        bool
	}{
		{"negative after", -1, 10, false},
		{"zero limit", 0, 0, false},
		{"negative limit", 0, -5, false},
		{"limit over the bound", 0, 1001, false},
		{"smallest limit", 0, 1, true},
		{"largest limit", 0, 1000, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			calls := b.repo.Calls("Events")
			_, err := b.svc.ReadEvents(b.ctx, nil, projectOne, int64(tt.after), tt.limit)
			if tt.valid {
				if err != nil {
					t.Fatalf("ReadEvents = %v, want nil", err)
				}
				return
			}
			if !errors.Is(err, train.ErrInvalidRequest) || b.repo.Calls("Events") != calls {
				t.Fatalf("ReadEvents = %v with %d store reads, want ErrInvalidRequest before any read", err, b.repo.Calls("Events")-calls)
			}
		})
	}
}

// TestWaitChangeAfterCommit checks that WaitChange returns once an operation
// has committed, and that an operation that was rejected does not move the
// sequence.
func TestWaitChangeAfterCommit(t *testing.T) {
	b := newBench(t)
	seen := b.svc.ChangeSeq()
	if _, err := b.svc.Alight(b.ctx, projectOne, unitA); !errors.Is(err, train.ErrUnitNotSubmitted) {
		t.Fatalf("Alight of an unsubmitted unit = %v, want ErrUnitNotSubmitted", err)
	}
	if got := b.svc.ChangeSeq(); got != seen {
		t.Fatalf("a rejected operation moved the sequence from %d to %d", seen, got)
	}
	b.seedTip("main")
	seen = b.svc.ChangeSeq()
	b.submit(request(unitA, approval1, "main"))
	got, err := b.svc.WaitChange(b.ctx, seen)
	if err != nil || got <= seen {
		t.Fatalf("WaitChange(%d) after a Submit = %d, %v; want a greater sequence at once", seen, got, err)
	}
	if got != b.svc.ChangeSeq() {
		t.Fatalf("WaitChange returned %d, ChangeSeq is %d", got, b.svc.ChangeSeq())
	}
}
